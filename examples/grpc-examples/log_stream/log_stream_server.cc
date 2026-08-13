// =============================================================================
// log_stream_server.cc - gRPC 服务端流式 RPC 示例：实时日志推送服务器
// =============================================================================
// 功能演示：
//   1. 服务端流式 RPC (Server Streaming)：客户端发一个请求，服务端返回消息流
//   2. 使用 ServerWriter<LogEntry> 向客户端持续推送日志
//   3. 线程池后台生成模拟日志（INFO / WARN / ERROR 三个级别）
//   4. follow=true 时持续推送（模拟 tail -f），follow=false 时推送 N 条后结束
//   5. 按客户端指定的 log_level 过滤日志
//
// 架构说明：
//   ┌─────────────┐        ┌──────────────────────────┐
//   │  日志生成器  │──push──│   日志缓冲区 (deque)      │
//   │ (线程池×3)  │        │  mutex + condition_var   │
//   └─────────────┘        └──────────┬───────────────┘
//                                    │ pop
//   ┌─────────────┐        ┌──────────▼───────────────┐
//   │  gRPC 线程   │◀──────│   SubscribeLogs()        │
//   │ (每RPC一线程) │  Write │   (过滤 + 推送)           │
//   └─────────────┘        └──────────────────────────┘
//
// 编译运行：
//   cmake --build build --config Release --target log_stream_server
//   .\build\log_stream\Release\log_stream_server.exe
// =============================================================================

#include <atomic>
#include <chrono>
#include <deque>
#include <future>
#include <iostream>
#include <mutex>
#include <random>
#include <string>
#include <vector>

#include <grpcpp/grpcpp.h>

#include "log_stream.grpc.pb.h"   // 由 proto 生成的头文件
#include "thread_pool.hpp"        // 共享线程池（上级目录）
#include "console_util.hpp"       // 共享终端 UTF-8 工具（上级目录）

using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::ServerWriter;
using grpc::Status;
using logstream::LogEntry;
using logstream::LogRequest;
using logstream::LogStream;

// =============================================================================
// LogStreamServiceImpl - 日志流服务实现
// =============================================================================
// 继承自 LogStream::Service（由 proto 编译器自动生成的基类）
// 需要重写 SubscribeLogs 方法实现服务端流式推送逻辑
// =============================================================================
class LogStreamServiceImpl final : public LogStream::Service {
public:
    // -------------------------------------------------------------------------
    // 构造函数：初始化并启动后台日志生成器
    // -------------------------------------------------------------------------
    // pool: 外部传入的线程池引用（由 main 函数管理生命周期）
    // -------------------------------------------------------------------------
    explicit LogStreamServiceImpl(ThreadPool& pool)
        : pool_(pool), sequence_(0), running_(true) {

        // 启动 3 个后台日志生成线程，模拟不同服务模块持续产生日志
        // 通过线程池的 submit() 提交任务，返回 future 用于后续同步
        for (int i = 0; i < 3; ++i) {
            generator_futures_.push_back(
                pool_.submit([this] { generateLoop(); }));
        }

        std::cout << "[服务器] 日志生成器已启动（3 个后台线程并行生成）" << std::endl;
    }

    // -------------------------------------------------------------------------
    // 析构函数：确保日志生成器停止
    // -------------------------------------------------------------------------
    ~LogStreamServiceImpl() {
        stop();
    }

    // -------------------------------------------------------------------------
    // stop - 停止日志生成器并等待所有生成线程退出
    // -------------------------------------------------------------------------
    // 使用 compare_exchange_strong 保证只执行一次停止逻辑
    // 等待所有 future 完成，确保不会有线程访问即将析构的成员变量
    // -------------------------------------------------------------------------
    void stop() {
        bool expected = true;
        if (!running_.compare_exchange_strong(expected, false)) {
            return;  // 已经停止过，直接返回（幂等）
        }

        // 唤醒所有在 buffer_cv_ 上等待的线程（包括生成器和订阅者）
        buffer_cv_.notify_all();

        // 等待所有生成器线程安全退出
        for (auto& f : generator_futures_) {
            if (f.valid()) {
                f.wait();
            }
        }

        std::cout << "[服务器] 日志生成器已全部停止" << std::endl;
    }

    // -------------------------------------------------------------------------
    // SubscribeLogs - 服务端流式 RPC 核心实现
    // -------------------------------------------------------------------------
    // 参数:
    //   context - gRPC 服务端上下文，可检测客户端是否取消、设置元数据等
    //   request - 客户端发送的订阅请求（client_id, log_level, max_entries, follow）
    //   writer  - ServerWriter 指针，调用 Write(entry) 将 LogEntry 推送给客户端
    //
    // 返回:
    //   Status::OK          - 正常结束（max_entries 达到或生成器停止）
    //   Status::CANCELLED   - 客户端主动断开连接
    //   Status::UNKNOWN     - 写入失败（网络异常等）
    // -------------------------------------------------------------------------
    Status SubscribeLogs(ServerContext* context,
                         const LogRequest* request,
                         ServerWriter<LogEntry>* writer) override {

        std::cout << "[服务器] 客户端 \"" << request->client_id()
                  << "\" 开始订阅日志"
                  << " [级别=" << request->log_level()
                  << ", max=" << request->max_entries()
                  << ", follow=" << (request->follow() ? "true" : "false")
                  << "]" << std::endl;

        const std::string& filter = request->log_level();
        int sent = 0;  // 已推送的日志条数

        // ==================== 主循环：持续推送日志 ====================
        while (true) {

            // 检查客户端是否已断开连接（客户端关闭或超时）
            if (context->IsCancelled()) {
                std::cout << "[服务器] 客户端 \"" << request->client_id()
                          << "\" 已断开连接" << std::endl;
                return Status::CANCELLED;
            }

            // 非持续模式（follow=false）：推送 max_entries 条后结束
            if (!request->follow() && sent >= request->max_entries()) {
                break;
            }

            // 从日志缓冲区获取下一条日志（阻塞等待，超时 500ms）
            LogEntry entry;
            if (!nextEntry(entry, 500)) {
                // 超时未获取到日志，检查生成器是否仍在运行
                if (!running_.load()) {
                    std::cout << "[服务器] 日志生成器已停止，结束订阅" << std::endl;
                    break;
                }
                continue;  // 仅超时，继续等待新日志
            }

            // 按客户端指定的日志级别过滤
            // "ALL" 表示不过滤，其他值必须精确匹配
            if (filter != "ALL" && filter != entry.level()) {
                continue;  // 级别不匹配，跳过此条日志
            }

            // 通过 ServerWriter 推送日志到客户端
            // Write() 返回 false 表示客户端已断开或写入失败
            if (!writer->Write(entry)) {
                std::cout << "[服务器] 客户端 \"" << request->client_id()
                          << "\" 写入失败（连接可能已断开）" << std::endl;
                return Status(grpc::StatusCode::UNKNOWN, "写入失败");
            }

            ++sent;
        }

        std::cout << "[服务器] 客户端 \"" << request->client_id()
                  << "\" 订阅结束，共推送 " << sent << " 条日志" << std::endl;
        return Status::OK;
    }

private:
    // -------------------------------------------------------------------------
    // generateLoop - 后台日志生成循环（在线程池的工作线程中执行）
    // -------------------------------------------------------------------------
    // 每个生成线程独立产生日志，推入共享缓冲区
    // 使用线程局部随机数生成器，避免多线程竞争
    // -------------------------------------------------------------------------
    void generateLoop() {
        // 线程局部随机数生成器（每个线程独立，无需加锁）
        std::mt19937 rng(std::random_device{}());
        std::uniform_int_distribution<int> level_dist(0, 2);                 // 0=INFO, 1=WARN, 2=ERROR
        std::uniform_int_distribution<int> source_dist(0, (int)sources_.size() - 1);
        std::uniform_int_distribution<int> msg_dist(0, (int)messages_.size() - 1);
        std::uniform_int_distribution<int> delay_dist(100, 400);             // 100~400ms 随机间隔

        while (running_.load()) {
            // 生成一条随机日志
            LogEntry entry = makeEntry(rng, level_dist, source_dist, msg_dist);

            // 将日志推入共享缓冲区（线程安全）
            {
                std::lock_guard<std::mutex> lock(buffer_mutex_);
                if (!running_.load()) break;  // 双重检查，防止在锁等待期间被停止

                buffer_.push_back(std::move(entry));

                // 限制缓冲区大小，防止无消费者时内存无限增长
                if (buffer_.size() > 500) {
                    buffer_.pop_front();  // 丢弃最旧的日志
                }
            }

            // 通知等待的订阅者有新日志可用
            buffer_cv_.notify_all();

            // 模拟日志产生的随机间隔
            std::this_thread::sleep_for(std::chrono::milliseconds(delay_dist(rng)));
        }
    }

    // -------------------------------------------------------------------------
    // makeEntry - 生成单条日志条目
    // -------------------------------------------------------------------------
    LogEntry makeEntry(std::mt19937& rng,
                       std::uniform_int_distribution<int>& level_dist,
                       std::uniform_int_distribution<int>& source_dist,
                       std::uniform_int_distribution<int>& msg_dist) {

        static const std::vector<std::string> levels = {"INFO", "WARN", "ERROR"};

        LogEntry entry;

        // 时间戳：Unix 毫秒级
        auto now = std::chrono::system_clock::now();
        entry.set_timestamp(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                now.time_since_epoch()).count());

        // 随机选择级别、来源、消息
        int lvl = level_dist(rng);
        entry.set_level(levels[lvl]);
        entry.set_source(sources_[source_dist(rng)]);
        entry.set_message(messages_[msg_dist(rng)]);

        // 全局递增序列号（原子操作，线程安全）
        entry.set_sequence(sequence_.fetch_add(1));

        return entry;
    }

    // -------------------------------------------------------------------------
    // nextEntry - 从缓冲区获取下一条日志（线程安全，带超时）
    // -------------------------------------------------------------------------
    // 返回 true 表示成功获取，false 表示超时或生成器已停止
    // -------------------------------------------------------------------------
    bool nextEntry(LogEntry& entry, int timeout_ms) {
        std::unique_lock<std::mutex> lock(buffer_mutex_);

        // 阻塞等待：缓冲区非空 或 生成器停止
        bool got = buffer_cv_.wait_for(lock,
            std::chrono::milliseconds(timeout_ms),
            [this] { return !buffer_.empty() || !running_.load(); });

        if (!got || buffer_.empty()) {
            return false;  // 超时或缓冲区为空
        }

        entry = std::move(buffer_.front());
        buffer_.pop_front();
        return true;
    }

    // ========================== 成员变量 ==========================

    ThreadPool&                          pool_;               // 线程池引用（外部管理生命周期）
    std::deque<LogEntry>                 buffer_;             // 日志缓冲区（生产者-消费者队列）
    std::mutex                           buffer_mutex_;       // 保护缓冲区的互斥锁
    std::condition_variable              buffer_cv_;          // 缓冲区条件变量（通知有新日志）
    std::atomic<bool>                    running_;            // 运行标志（false 时停止生成）
    std::atomic<int>                     sequence_;           // 全局序列号计数器

    std::vector<std::future<void>>       generator_futures_;  // 生成器线程的 future（用于停止时同步）

    // 日志来源列表（模拟不同微服务模块）
    const std::vector<std::string> sources_ = {
        "AuthService", "OrderService", "PaymentService",
        "Database", "Gateway", "CacheManager"
    };

    // 日志消息模板列表（按级别分类，实际随机选取）
    const std::vector<std::string> messages_ = {
        // INFO 级别消息
        "用户登录成功", "订单已创建", "配置已重新加载", "缓存已刷新",
        "健康检查通过", "定时任务执行完成", "用户注销", "数据同步完成",
        // WARN 级别消息
        "连接池接近上限", "响应时间超过阈值", "缓存命中率偏低",
        "磁盘使用率超过80%", "重试第2次", "慢查询检测",
        // ERROR 级别消息
        "数据库连接失败", "支付接口超时", "认证服务不可用",
        "消息队列积压", "空指针异常", "重试第3次仍失败"
    };
};

// =============================================================================
// main - 启动 gRPC 日志流服务器
// =============================================================================
int main() {
    // 设置 Windows 终端为 UTF-8 编码，确保中文正确显示
    SetConsoleUtf8();

    try {
        // ==================== 1. 创建线程池 ====================
        // 4 个工作线程：3 个用于日志生成，剩余 1 个用于其他任务
        ThreadPool pool(4);

        // ==================== 2. 创建服务实现 ====================
        // 构造时自动启动 3 个后台日志生成线程
        LogStreamServiceImpl service(pool);

        // ==================== 3. 构建 gRPC 服务器 ====================
        ServerBuilder builder;
        builder.AddListeningPort("0.0.0.0:50053",       // 监听所有网卡的 50053 端口
                                 grpc::InsecureServerCredentials());  // 明文传输（生产环境应使用 TLS）
        builder.RegisterService(&service);               // 注册日志流服务

        // ==================== 4. 启动服务器 ====================
        std::unique_ptr<Server> server(builder.BuildAndStart());

        std::cout << "========================================"   << std::endl;
        std::cout << "  gRPC 日志流服务器已启动"                   << std::endl;
        std::cout << "  监听端口: 0.0.0.0:50053"                  << std::endl;
        std::cout << "  RPC 模式: Server Streaming（服务端流式）"  << std::endl;
        std::cout << "========================================"   << std::endl;
        std::cout << std::endl;
        std::cout << "等待客户端订阅..." << std::endl;
        std::cout << "按回车键停止服务器..." << std::endl;

        // 等待用户按回车键
        std::cin.get();

        // ==================== 5. 优雅关闭 ====================
        // 顺序：先停止日志生成器 → 再关闭 gRPC 服务器
        service.stop();       // 停止后台日志生成，让正在进行的 SubscribeLogs 循环退出
        server->Shutdown();   // 停止接受新 RPC，取消正在进行的 RPC
        server->Wait();       // 等待所有 RPC 处理完成

        std::cout << "[服务器] 已关闭" << std::endl;
    }
    catch (const std::exception& e) {
        std::cerr << "[错误] 服务器异常: " << e.what() << std::endl;
    }

    // Windows 控制台程序：等待用户按回车键后再退出，防止窗口闪退
    std::cout << "按回车键退出..." << std::endl;
    std::cin.get();
    return 0;
}
