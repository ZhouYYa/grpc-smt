// =============================================================================
// config_server.cc - 配置查询服务端 (Unary RPC + Server Streaming)
// =============================================================================
// 本文件实现 ConfigService 的四个 RPC：
//   1. GetConfig   —— Unary：根据 key 查询单个配置
//   2. SetConfig   —— Unary：更新/新增配置
//   3. ListConfigs —— Unary：列出所有配置（支持前缀过滤）
//   4. WatchConfig —— Server Streaming：持续推送配置变更通知
//
// 架构设计：
//   - 配置存储：std::map<std::string, ConfigItem>（内存模拟配置中心）
//   - 后台变更模拟器：运行在线程池中，每隔 2~3 秒随机修改一个配置项
//   - 订阅通知机制：WatchConfig 创建订阅者，后台变更器通过条件变量推送
//
// 线程池的作用：
//   gRPC 同步服务端自带线程池处理 RPC 请求，但我们的"后台配置变更模拟器"
//   是一个独立的长时任务，放在自定义线程池中运行，与 gRPC 的请求处理解耦。
//   这样配置变更的产生（生产者）与推送（消费者）分离，更贴近真实配置中心。
//
// 监听端口：50054
// =============================================================================

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <ctime>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <queue>
#include <random>
#include <string>
#include <thread>
#include <vector>

// gRPC 与 protobuf 头文件（由 CMake 生成的代码提供）
#include <grpcpp/grpcpp.h>
#include "config_query.pb.h"
#include "config_query.grpc.pb.h"

// 共享头文件（上级目录，已通过顶层 CMake 的 include_directories 包含）
#include "console_util.hpp"
#include "thread_pool.hpp"

// 配置中心服务端监听端口
static const std::string SERVER_ADDRESS = "0.0.0.0:50054";

// =========================================================================
// ConfigServiceImpl - 配置服务实现类
// =========================================================================
// 继承自 configquery::ConfigService::Service（gRPC 同步服务基类）
// gRPC 会为每个 RPC 自动创建工作线程调用对应方法，无需手动管理线程。
//
// 成员变量初始化顺序说明：
//   成员按声明顺序初始化，析构按逆序进行。
//   stop_ 先于 pool_ 析构，但 stop_ 是 atomic 无副作用；
//   关键是析构函数体先执行（设置 stop_=true），再析构 pool_（join 工作线程），
//   保证后台线程能检测到停止信号后安全退出。
// =========================================================================
class ConfigServiceImpl final
    : public configquery::ConfigService::Service {
public:
    // 前置声明订阅者结构体（AddSubscriber 的返回类型需要用到）
    struct Subscriber;

    // 构造函数：初始化线程池、随机数、默认配置，并启动后台变更模拟器
    ConfigServiceImpl() : pool_(2), stop_(false), next_sub_id_(0) {
        rng_.seed(static_cast<unsigned>(std::time(nullptr)));
        InitDefaultConfigs();
        // 在线程池中启动后台配置变更模拟器（生产者线程）
        pool_.submit([this] { BackgroundMutator(); });
    }

    // 析构函数：通知后台线程停止，线程池析构时会 join 等待其退出
    ~ConfigServiceImpl() {
        stop_ = true;
        sub_cv_.notify_all();  // 唤醒所有阻塞在条件变量上的 WatchConfig
        // pool_ 析构时自动 join 工作线程（后台线程检测到 stop_ 后退出）
    }

    // ----------------------------------------------------------------------
    // GetConfig：查询单个配置项（Unary RPC）
    // ----------------------------------------------------------------------
    // 参数：
    //   context - gRPC 上下文（可获取客户端元数据、设置 deadline 等）
    //   request - 请求消息，包含要查询的 key
    //   response- 响应消息，填充查询结果
    // 返回：Status::OK 表示 RPC 调用成功（不代表配置一定存在）
    // ----------------------------------------------------------------------
    grpc::Status GetConfig(grpc::ServerContext* context,
                           const configquery::GetConfigRequest* request,
                           configquery::ConfigResponse* response) override {
        // 加锁读取配置（后台线程可能在同时修改）
        std::lock_guard<std::mutex> lock(mutex_);

        const std::string& key = request->key();
        auto it = configs_.find(key);

        if (it == configs_.end()) {
            // 配置不存在：返回失败状态（但 RPC 调用本身是成功的）
            response->set_success(false);
            response->set_message("配置项不存在: " + key);
            std::cout << "  [GetConfig] 查询失败（不存在）: " << key << std::endl;
        } else {
            // 配置存在：填充响应
            response->set_success(true);
            response->set_message("查询成功");
            *response->mutable_item() = it->second;
            std::cout << "  [GetConfig] 查询成功: " << key
                      << " = " << it->second.value() << std::endl;
        }
        return grpc::Status::OK;
    }

    // ----------------------------------------------------------------------
    // SetConfig：更新或新增配置项（Unary RPC）
    // ----------------------------------------------------------------------
    grpc::Status SetConfig(grpc::ServerContext* context,
                           const configquery::SetConfigRequest* request,
                           configquery::ConfigResponse* response) override {
        const std::string& key   = request->key();
        const std::string& value = request->value();

        // 第一步：加锁更新配置存储，记录旧值
        std::string old_value;
        bool existed = false;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto it = configs_.find(key);
            if (it != configs_.end()) {
                old_value = it->second.value();
                existed = true;
            }

            // 写入/更新配置项
            configquery::ConfigItem& item = configs_[key];
            item.set_key(key);
            item.set_value(value);
            // 新增配置时设置默认描述，更新时保留原描述
            if (!existed) {
                item.set_description("用户动态添加的配置项");
            }
            item.set_updated_at(std::time(nullptr));

            *response->mutable_item() = item;
        }

        // 第二步：通知所有 WatchConfig 订阅者（不加 mutex_ 锁，避免死锁）
        NotifyChange(key, old_value, value);

        response->set_success(true);
        response->set_message(existed ? "配置更新成功" : "配置新增成功");

        std::cout << "  [SetConfig] " << (existed ? "更新" : "新增")
                  << ": " << key << " = " << value
                  << "（旧值: " << old_value << "）" << std::endl;

        return grpc::Status::OK;
    }

    // ----------------------------------------------------------------------
    // ListConfigs：列出所有配置项（Unary RPC，支持前缀过滤）
    // ----------------------------------------------------------------------
    grpc::Status ListConfigs(grpc::ServerContext* context,
                             const configquery::ListConfigsRequest* request,
                             configquery::ConfigListResponse* response) override {
        std::lock_guard<std::mutex> lock(mutex_);

        const std::string& prefix = request->prefix();
        int count = 0;

        // 遍历所有配置项，按前缀过滤
        for (const auto& [k, item] : configs_) {
            // 空前缀 = 列出全部；否则检查 key 是否以 prefix 开头
            if (prefix.empty() || k.compare(0, prefix.size(), prefix) == 0) {
                // repeated 字段用 add_xxx() 逐个添加
                *response->add_items() = item;
                ++count;
            }
        }
        response->set_total(count);

        std::cout << "  [ListConfigs] 前缀='" << prefix
                  << "' 匹配到 " << count << " 条配置" << std::endl;

        return grpc::Status::OK;
    }

    // ----------------------------------------------------------------------
    // WatchConfig：监听配置变更（Server Streaming RPC）
    // ----------------------------------------------------------------------
    // 客户端发送一次 WatchRequest，服务端持续通过 writer 推送 ConfigChange。
    //
    // 工作流程：
    //   1. 创建订阅者，加入订阅者列表
    //   2. 循环等待变更通知（通过条件变量 + 超时轮询）
    //   3. 收到变更后按前缀过滤，通过 writer->Write() 推送给客户端
    //   4. 客户端断开（IsCancelled）或服务端关闭（stop_）时退出
    //
    // 为什么用 wait_for 而不是 wait：
    //   条件变量 wait 会一直阻塞直到被 notify。但客户端断开连接时，
    //   gRPC 不会 notify 我们的 cv，所以需要超时轮询来检测 IsCancelled()。
    // ----------------------------------------------------------------------
    grpc::Status WatchConfig(grpc::ServerContext* context,
                             const configquery::WatchRequest* request,
                             grpc::ServerWriter<configquery::ConfigChange>* writer) override {
        const std::string& prefix = request->prefix();

        // 创建订阅者，获取其专属的消息队列
        int sub_id = 0;
        auto sub = AddSubscriber(sub_id);

        std::cout << "  [WatchConfig] 客户端开始监听，前缀='" << prefix
                  << "'（订阅ID=" << sub_id << "）" << std::endl;

        configquery::ConfigChange change;
        int push_count = 0;

        while (true) {
            // 检查客户端是否断开或服务端是否关闭
            if (context->IsCancelled() || stop_) break;

            bool got_change = false;
            {
                std::unique_lock<std::mutex> lock(sub_mutex_);
                // 等待变更通知，1 秒超时用于定期检测客户端断开
                sub_cv_.wait_for(lock, std::chrono::seconds(1), [&] {
                    return stop_ || context->IsCancelled() || !sub->queue.empty();
                });

                // 再次检查退出条件
                if (stop_ || context->IsCancelled()) break;

                // 取出队列中的变更消息（可能为空，表示超时）
                if (!sub->queue.empty()) {
                    change = sub->queue.front();
                    sub->queue.pop();
                    got_change = true;
                }
            }

            if (!got_change) continue;  // 超时，无变更，继续等待

            // 前缀过滤：只推送匹配前缀的变更
            if (!prefix.empty() &&
                change.key().compare(0, prefix.size(), prefix) != 0) {
                continue;
            }

            // 通过流写入器推送变更（Write 阻塞直到发送完成）
            if (!writer->Write(change)) {
                // Write 返回 false 表示流已断开（客户端关闭）
                std::cout << "  [WatchConfig] 客户端断开连接" << std::endl;
                break;
            }

            ++push_count;
            std::cout << "  [WatchConfig] 推送 #" << push_count
                      << ": " << change.key()
                      << " [" << change.old_value()
                      << " -> " << change.new_value() << "]" << std::endl;
        }

        // 清理：从订阅者列表中移除
        RemoveSubscriber(sub_id);
        std::cout << "  [WatchConfig] 监听结束（订阅ID=" << sub_id
                  << "），共推送 " << push_count << " 条变更" << std::endl;
        return grpc::Status::OK;
    }

private:
    // ----------------------------------------------------------------------
    // 初始化默认配置项
    // ----------------------------------------------------------------------
    void InitDefaultConfigs() {
        // 辅助 lambda：快速添加配置项
        auto add = [this](const std::string& key,
                          const std::string& value,
                          const std::string& desc) {
            configquery::ConfigItem item;
            item.set_key(key);
            item.set_value(value);
            item.set_description(desc);
            item.set_updated_at(std::time(nullptr));
            configs_[key] = item;
        };

        // 预置一批配置项，覆盖服务器、日志、缓存、数据库等常见配置
        add("server.port",    "50054",         "服务监听端口");
        add("server.name",    "config-center", "服务名称");
        add("server.threads", "8",             "工作线程数");
        add("log.level",      "INFO",          "日志级别(DEBUG/INFO/WARN/ERROR)");
        add("log.path",       "/var/log/config.log", "日志文件路径");
        add("cache.size",     "1024",          "缓存容量(条目数)");
        add("cache.ttl",      "300",           "缓存过期时间(秒)");
        add("db.host",        "127.0.0.1",     "数据库主机地址");
        add("db.port",        "3306",          "数据库端口");
        add("db.name",        "config_db",     "数据库名称");

        std::cout << "已加载 " << configs_.size() << " 条默认配置" << std::endl;
    }

    // ----------------------------------------------------------------------
    // 后台配置变更模拟器（在线程池中运行）
    // ----------------------------------------------------------------------
    // 每隔 2~3 秒随机选取一个配置项，修改其值，并通知所有订阅者。
    // 模拟真实场景中外部系统（如运维平台）修改配置的行为。
    // ----------------------------------------------------------------------
    void BackgroundMutator() {
        std::cout << "  [后台变更器] 已启动，将定期随机修改配置" << std::endl;

        while (!stop_) {
            // 随机休眠 2~3 秒（模拟配置变更的随机间隔）
            int delay_ms = 2000 + (RandomInt() % 1000);  // 2000~2999 ms
            std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));

            if (stop_) break;

            // 第一步：加锁选取随机配置并修改
            std::string key, old_value, new_value;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                if (configs_.empty()) continue;

                // 收集所有 key 到 vector，便于随机访问
                std::vector<std::string> keys;
                keys.reserve(configs_.size());
                for (const auto& [k, v] : configs_) {
                    keys.push_back(k);
                }

                // 随机选一个 key
                key = keys[RandomInt() % keys.size()];
                auto it = configs_.find(key);
                old_value = it->second.value();

                // 生成新值（模拟外部修改）
                new_value = "val_" + std::to_string(RandomInt() % 10000);
                it->second.set_value(new_value);
                it->second.set_updated_at(std::time(nullptr));
            }

            // 第二步：通知所有订阅者（不加 mutex_ 锁）
            NotifyChange(key, old_value, new_value);

            std::cout << "  [后台变更器] " << key
                      << ": " << old_value << " -> " << new_value << std::endl;
        }

        std::cout << "  [后台变更器] 已停止" << std::endl;
    }

    // ----------------------------------------------------------------------
    // 通知所有订阅者：将变更消息推入每个订阅者的队列
    // ----------------------------------------------------------------------
    void NotifyChange(const std::string& key,
                      const std::string& old_value,
                      const std::string& new_value) {
        // 构造变更消息
        configquery::ConfigChange change;
        change.set_key(key);
        change.set_old_value(old_value);
        change.set_new_value(new_value);
        change.set_timestamp(std::time(nullptr));

        // 加锁，将消息推入所有订阅者的队列
        std::lock_guard<std::mutex> lock(sub_mutex_);
        for (auto& [id, sub] : subscribers_) {
            sub->queue.push(change);
        }
        // 唤醒所有等待中的 WatchConfig 处理线程
        sub_cv_.notify_all();
    }

    // ----------------------------------------------------------------------
    // 添加订阅者，返回其 shared_ptr 和 ID
    // ----------------------------------------------------------------------
    std::shared_ptr<Subscriber> AddSubscriber(int& id_out) {
        std::lock_guard<std::mutex> lock(sub_mutex_);
        int id = next_sub_id_++;
        auto sub = std::make_shared<Subscriber>();
        subscribers_[id] = sub;
        id_out = id;
        return sub;
    }

    // ----------------------------------------------------------------------
    // 移除订阅者
    // ----------------------------------------------------------------------
    void RemoveSubscriber(int id) {
        std::lock_guard<std::mutex> lock(sub_mutex_);
        subscribers_.erase(id);
    }

    // 返回一个非负随机整数
    int RandomInt() {
        std::lock_guard<std::mutex> lock(rng_mutex_);
        return dist_(rng_);
    }

private:
    // ---- 配置存储 ----
    std::map<std::string, configquery::ConfigItem> configs_;  // key -> ConfigItem
    std::mutex mutex_;                                        // 保护 configs_

    // ---- 线程池与停止标志 ----
    // 注意声明顺序：stop_ 在 pool_ 之前，析构时 pool_ 先析构（join 线程），
    // 但析构函数体已先设置 stop_=true，所以后台线程能安全退出。
    ThreadPool       pool_;     // 线程池（运行后台变更模拟器）
    std::atomic<bool> stop_;    // 全局停止标志

    // ---- 订阅者管理（发布-订阅模式）----
    // 每个 WatchConfig 调用创建一个 Subscriber，拥有独立的消息队列。
    // 后台变更器和 SetConfig 产生变更时，推入所有订阅者的队列。
    struct Subscriber {
        std::queue<configquery::ConfigChange> queue;  // 待推送的变更消息队列
    };
    std::mutex                            sub_mutex_;      // 保护 subscribers_
    std::condition_variable               sub_cv_;         // 通知 WatchConfig 有新变更
    std::map<int, std::shared_ptr<Subscriber>> subscribers_;  // 订阅者列表
    std::atomic<int>                      next_sub_id_;    // 下一个订阅者 ID

    // ---- 随机数生成器 ----
    std::mt19937                        rng_;
    std::uniform_int_distribution<int>  dist_{0, 100000};
    std::mutex                          rng_mutex_;
};

// =========================================================================
// main - 服务端入口
// =========================================================================
int main() {
    // 设置 Windows 终端为 UTF-8，确保中文正常显示
    SetConsoleUtf8();

    try {
        std::cout << "========================================" << std::endl;
        std::cout << "   配置查询服务端 (gRPC Unary 示例)" << std::endl;
        std::cout << "   监听地址: " << SERVER_ADDRESS << std::endl;
        std::cout << "========================================" << std::endl;

        // 创建服务实现实例（构造时自动启动后台变更模拟器）
        ConfigServiceImpl service;

        // 创建 ServerBuilder，配置监听地址和服务的 RPC
        grpc::ServerBuilder builder;
        builder.AddListeningPort(SERVER_ADDRESS,
                                 grpc::InsecureServerCredentials());

        // 注册服务（gRPC 会自动分发请求到对应的 RPC 方法）
        builder.RegisterService(&service);

        // 构建并启动服务器（BuildAndStart 返回后服务器已在后台运行）
        std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
        std::cout << "\n服务端已启动，等待客户端连接..." << std::endl;
        std::cout << "支持的操作: GetConfig / SetConfig / ListConfigs / WatchConfig" << std::endl;
        std::cout << "\n（服务端运行中，按回车键停止服务并退出）" << std::endl;

        // 等待用户按回车键，然后优雅关闭
        std::cin.get();

        // 优雅关闭：给正在处理的 RPC 30 秒的完成时间
        server->Shutdown(std::chrono::system_clock::now()
                         + std::chrono::seconds(30));
        std::cout << "服务端已停止。" << std::endl;

    } catch (const std::exception& e) {
        // 捕获并报告异常
        std::cerr << "服务端异常: " << e.what() << std::endl;
        std::cerr << "按回车键退出...";
        std::cin.get();
        return 1;
    }

    return 0;
}
