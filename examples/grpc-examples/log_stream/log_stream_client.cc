// =============================================================================
// log_stream_client.cc - gRPC 服务端流式 RPC 示例：日志流客户端
// =============================================================================
// 功能演示：
//   1. 使用 ClientReader<LogEntry> 读取服务端推送的日志流
//   2. 支持命令行参数配置：服务器地址、日志级别、条数、是否 follow
//   3. 彩色输出不同级别日志（INFO 绿色 / WARN 黄色 / ERROR 红色）
//   4. 显示时间戳、级别、来源、序列号等完整日志信息
//
// 命令行用法：
//   log_stream_client [服务器地址] [级别] [条数] [follow]
//
// 示例：
//   log_stream_client 127.0.0.1:50053 ALL 10 false    # 获取 10 条所有级别日志
//   log_stream_client 127.0.0.1:50053 ERROR 0 true    # 持续跟踪 ERROR 日志
//   log_stream_client 127.0.0.1:50053 INFO 5 false    # 获取 5 条 INFO 日志
//
// 编译运行：
//   cmake --build build --config Release --target log_stream_client
//   .\build\log_stream\Release\log_stream_client.exe 127.0.0.1:50053 ALL 10 false
// =============================================================================

#include <chrono>
#include <cstdint>
#include <ctime>
#include <iostream>
#include <string>

#include <grpcpp/grpcpp.h>

#include "log_stream.grpc.pb.h"   // 由 proto 生成的头文件
#include "console_util.hpp"       // 共享终端 UTF-8 工具（上级目录）

using grpc::Channel;
using grpc::ClientContext;
using grpc::ClientReader;
using grpc::Status;
using logstream::LogEntry;
using logstream::LogRequest;
using logstream::LogStream;

// =============================================================================
// ANSI 终端颜色码
// =============================================================================
// Windows 10+ 支持 ANSI 转义序列，需通过 EnableAnsiColors() 启用虚拟终端处理
// 格式: \033[<code>m  其中 code 为颜色代码
// =============================================================================
namespace color {
    constexpr const char* GREEN  = "\033[32m";  // INFO  - 绿色
    constexpr const char* YELLOW = "\033[33m";  // WARN  - 黄色
    constexpr const char* RED    = "\033[31m";  // ERROR - 红色
    constexpr const char* CYAN   = "\033[36m";  // 辅助信息 - 青色
    constexpr const char* BOLD   = "\033[1m";   // 加粗
    constexpr const char* RESET  = "\033[0m";   // 重置所有样式
}

// =============================================================================
// EnableAnsiColors - 启用 Windows 终端的 ANSI 转义序列支持
// =============================================================================
// Windows 10 1607 之前，控制台不支持 ANSI 颜色转义序列
// 需要调用 SetConsoleMode 启用 ENABLE_VIRTUAL_TERMINAL_PROCESSING 标志
// =============================================================================
inline void EnableAnsiColors() {
#ifdef _WIN32
    HANDLE hOut = GetStdHandle(STD_OUTPUT_HANDLE);
    if (hOut == INVALID_HANDLE_VALUE) return;
    DWORD dwMode = 0;
    if (!GetConsoleMode(hOut, &dwMode)) return;
    dwMode |= ENABLE_VIRTUAL_TERMINAL_PROCESSING;
    SetConsoleMode(hOut, dwMode);
#endif
}

// =============================================================================
// GetLevelColor - 根据日志级别返回对应的 ANSI 颜色码
// =============================================================================
inline const char* GetLevelColor(const std::string& level) {
    if (level == "INFO")  return color::GREEN;
    if (level == "WARN")  return color::YELLOW;
    if (level == "ERROR") return color::RED;
    return color::RESET;  // 未知级别，使用默认颜色
}

// =============================================================================
// FormatTimestamp - 将 Unix 毫秒时间戳格式化为可读时间字符串
// =============================================================================
// 输入: 1700000000123 (毫秒)
// 输出: "12:26:40.123"
// =============================================================================
std::string FormatTimestamp(int64_t ms) {
    auto secs = ms / 1000;
    auto millis = ms % 1000;
    std::time_t t = static_cast<std::time_t>(secs);
    std::tm tm{};
#ifdef _WIN32
    localtime_s(&tm, &t);     // Windows 线程安全版本
#else
    localtime_r(&t, &tm);     // POSIX 线程安全版本
#endif
    char buf[32];
    std::strftime(buf, sizeof(buf), "%H:%M:%S", &tm);

    // 拼接毫秒部分（补零到 3 位）
    char result[40];
    snprintf(result, sizeof(result), "%s.%03d", buf, static_cast<int>(millis));
    return std::string(result);
}

// =============================================================================
// PrintUsage - 打印命令行使用说明
// =============================================================================
void PrintUsage(const char* program_name) {
    std::cout << "用法: " << program_name
              << " [服务器地址] [级别] [条数] [follow]" << std::endl;
    std::cout << std::endl;
    std::cout << "参数说明:" << std::endl;
    std::cout << "  服务器地址  gRPC 服务器地址 (默认: 127.0.0.1:50053)" << std::endl;
    std::cout << "  级别        日志级别过滤: INFO / WARN / ERROR / ALL (默认: ALL)" << std::endl;
    std::cout << "  条数        最大获取条数，follow=true 时忽略 (默认: 10)" << std::endl;
    std::cout << "  follow      是否持续跟踪: true / false (默认: false)" << std::endl;
    std::cout << std::endl;
    std::cout << "示例:" << std::endl;
    std::cout << "  " << program_name << " 127.0.0.1:50053 ALL 10 false" << std::endl;
    std::cout << "  " << program_name << " 127.0.0.1:50053 ERROR 0 true" << std::endl;
}

// =============================================================================
// main - 日志流客户端入口
// =============================================================================
int main(int argc, char* argv[]) {
    // 设置 Windows 终端 UTF-8 编码 + 启用 ANSI 颜色
    SetConsoleUtf8();
    EnableAnsiColors();

    try {
        // ==================== 1. 解析命令行参数 ====================
        // 用法: log_stream_client [服务器地址] [级别] [条数] [follow]
        std::string server_address = "127.0.0.1:50053";
        std::string log_level      = "ALL";
        int         max_entries    = 10;
        bool        follow         = false;

        if (argc >= 2) server_address = argv[1];
        if (argc >= 3) log_level      = argv[2];
        if (argc >= 4) max_entries    = std::atoi(argv[3]);
        if (argc >= 5) {
            std::string f = argv[4];
            follow = (f == "true" || f == "1" || f == "TRUE");
        }

        // 打印参数无效时显示帮助
        if (log_level != "INFO" && log_level != "WARN" &&
            log_level != "ERROR" && log_level != "ALL") {
            std::cerr << "[错误] 无效的日志级别: " << log_level << std::endl;
            PrintUsage(argv[0]);
            std::cout << "按回车键退出..." << std::endl;
            std::cin.get();
            return 1;
        }

        // ==================== 2. 打印连接信息 ====================
        std::cout << color::CYAN;
        std::cout << "========================================"   << std::endl;
        std::cout << "  gRPC 日志流客户端"                        << std::endl;
        std::cout << "  服务器:   " << server_address             << std::endl;
        std::cout << "  级别:     " << log_level                  << std::endl;
        std::cout << "  条数:     " << max_entries                << std::endl;
        std::cout << "  follow:   " << (follow ? "true" : "false") << std::endl;
        std::cout << "========================================"   << std::endl;
        std::cout << color::RESET;
        std::cout << std::endl;

        // ==================== 3. 创建 gRPC Channel 和 Stub ====================
        // Channel 表示到服务器的连接（可复用）
        // Stub 是服务代理，通过它调用远程方法
        auto channel = grpc::CreateChannel(
            server_address,
            grpc::InsecureChannelCredentials());  // 明文传输

        std::unique_ptr<LogStream::Stub> stub = LogStream::NewStub(channel);

        // ==================== 4. 构造订阅请求 ====================
        LogRequest request;
        // 使用时间戳生成客户端 ID（保证每次运行不同）
        auto now = std::chrono::system_clock::now();
        auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            now.time_since_epoch()).count();
        request.set_client_id("client-" + std::to_string(ms % 1000000));
        request.set_log_level(log_level);
        request.set_max_entries(max_entries);
        request.set_follow(follow);

        std::cout << "正在连接服务器 " << server_address << " ..." << std::endl;

        // ==================== 5. 发起服务端流式 RPC 调用 ====================
        // stub->SubscribeLogs() 返回 ClientReader<LogEntry> 指针
        // 该调用不会阻塞，需要通过 reader->Read() 逐条读取响应
        ClientContext context;
        std::unique_ptr<ClientReader<LogEntry>> reader(
            stub->SubscribeLogs(&context, request));

        // ==================== 6. 读取日志流 ====================
        LogEntry entry;
        int received = 0;

        std::cout << std::endl;
        std::cout << "--- 日志流开始 ---" << std::endl;
        std::cout << std::endl;

        // Read() 返回 true 表示成功读取一条消息
        // 返回 false 表示流已结束（服务端关闭或发生错误）
        while (reader->Read(&entry)) {
            const char* color = GetLevelColor(entry.level());

            // 彩色输出日志条目
            // 格式: [时间] [级别] [来源] #序号 消息内容
            std::cout << color
                      << "[" << FormatTimestamp(entry.timestamp()) << "] "
                      << "[" << entry.level() << "] "
                      << "[" << entry.source() << "] "
                      << "#" << entry.sequence() << " "
                      << entry.message()
                      << color::RESET
                      << std::endl;

            ++received;
        }

        std::cout << std::endl;
        std::cout << "--- 日志流结束 ---" << std::endl;

        // ==================== 7. 检查流结束状态 ====================
        // Finish() 返回 RPC 的最终状态
        Status status = reader->Finish();
        if (status.ok()) {
            std::cout << color::GREEN
                      << "成功接收 " << received << " 条日志"
                      << color::RESET << std::endl;
        } else {
            std::cout << color::RED
                      << "RPC 失败: " << status.error_message()
                      << " (错误码=" << status.error_code() << ")"
                      << color::RESET << std::endl;
        }
    }
    catch (const std::exception& e) {
        std::cerr << color::RED << "[错误] 客户端异常: " << e.what()
                  << color::RESET << std::endl;
    }

    // Windows 控制台程序：等待用户按回车键后再退出
    std::cout << std::endl;
    std::cout << "按回车键退出..." << std::endl;
    std::cin.get();
    return 0;
}
