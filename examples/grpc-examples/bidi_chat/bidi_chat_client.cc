// =============================================================================
// bidi_chat_client.cc - gRPC 双向流式 RPC 示例：实时聊天客户端
// =============================================================================
// 功能演示：
//   1. 使用 ClientReaderWriter<ChatMessage, ChatMessage> 实现双向流式通信
//   2. 两个线程并发工作：
//      - 发送线程（主线程）：读取用户输入，构造消息并通过 Write() 发送
//      - 接收线程（子线程）：通过 Read() 接收服务端推送的消息并显示
//   3. 启动时输入昵称，发送 JOIN 消息通知服务器
//   4. 输入 "quit" 退出，先发送 LEAVE 消息再关闭流
//   5. 彩色显示不同类型的消息（系统消息、自己的消息、他人的消息）
//
// 架构说明：
//
//   ┌─────────────────┐         ┌──────────────────┐
//   │   主线程（发送）  │         │  子线程（接收）    │
//   │                  │         │                  │
//   │  读取用户输入     │         │  stream->Read()  │
//   │       ↓          │         │       ↓          │
//   │  构造 ChatMessage │         │  显示消息内容     │
//   │       ↓          │         │                  │
//   │  stream->Write() │         │  (循环直到流关闭) │
//   │                  │         │                  │
//   │  "quit" → LEAVE  │         │                  │
//   │  → WritesDone()  │         │                  │
//   └────────┬─────────┘         └────────┬─────────┘
//            │                            │
//            └──────── 共享 stream ────────┘
//
//   gRPC 的 ClientReaderWriter 支持在不同线程同时调用 Read() 和 Write()，
//   二者互不阻塞，实现真正的全双工通信。
//
// 命令行用法：
//   bidi_chat_client [服务器地址]
//
// 示例：
//   bidi_chat_client                         # 默认连接 127.0.0.1:50055
//   bidi_chat_client 127.0.0.1:50055         # 指定服务器地址
//
// 编译运行：
//   cmake --build build --config Release --target bidi_chat_client
//   .\build\bidi_chat\Release\bidi_chat_client.exe
// =============================================================================

#include <atomic>
#include <chrono>
#include <cstdint>
#include <ctime>
#include <iostream>
#include <string>
#include <thread>

#include <grpcpp/grpcpp.h>

#include "bidi_chat.grpc.pb.h"   // 由 proto 生成的头文件
#include "console_util.hpp"       // 共享终端 UTF-8 工具（上级目录）

using grpc::Channel;
using grpc::ClientContext;
using grpc::ClientReaderWriter;
using grpc::Status;
using bidi_chat::ChatMessage;
using bidi_chat::ChatService;

// =============================================================================
// ANSI 终端颜色码
// =============================================================================
// Windows 10+ 支持 ANSI 转义序列，需通过 EnableAnsiColors() 启用虚拟终端处理
// 格式: \033[<code>m  其中 code 为颜色代码
// =============================================================================
namespace color {
    constexpr const char* GREEN  = "\033[32m";  // 自己的消息 - 绿色
    constexpr const char* CYAN   = "\033[36m";  // 系统消息 - 青色
    constexpr const char* YELLOW = "\033[33m";  // 其他用户 - 黄色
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
// FormatTimestamp - 将 Unix 毫秒时间戳格式化为可读时间字符串
// =============================================================================
// 输入: 1700000000123 (毫秒)
// 输出: "12:26:40"
// =============================================================================
std::string FormatTimestamp(int64_t ms) {
    auto secs = ms / 1000;
    std::time_t t = static_cast<std::time_t>(secs);
    std::tm tm{};
#ifdef _WIN32
    localtime_s(&tm, &t);      // Windows 线程安全版本
#else
    localtime_r(&t, &tm);      // POSIX 线程安全版本
#endif
    char buf[32];
    std::strftime(buf, sizeof(buf), "%H:%M:%S", &tm);
    return std::string(buf);
}

// =============================================================================
// nowMillis - 获取当前 Unix 毫秒时间戳
// =============================================================================
int64_t nowMillis() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

// =============================================================================
// main - 聊天客户端入口
// =============================================================================
int main(int argc, char* argv[]) {
    // 设置 Windows 终端 UTF-8 编码 + 启用 ANSI 颜色
    SetConsoleUtf8();
    EnableAnsiColors();

    try {
        // ==================== 1. 解析命令行参数 ====================
        std::string server_address = "127.0.0.1:50055";
        if (argc >= 2) {
            server_address = argv[1];
        }

        // ==================== 2. 打印客户端信息 ====================
        std::cout << color::CYAN;
        std::cout << "========================================"       << std::endl;
        std::cout << "  gRPC 双向流式聊天客户端"                       << std::endl;
        std::cout << "  服务器:   " << server_address                  << std::endl;
        std::cout << "  RPC 模式: Bidirectional Streaming（双向流式）" << std::endl;
        std::cout << "========================================"       << std::endl;
        std::cout << color::RESET;
        std::cout << std::endl;

        // ==================== 3. 输入昵称 ====================
        std::cout << "请输入你的昵称: ";
        std::string nickname;
        std::getline(std::cin, nickname);
        if (nickname.empty()) {
            nickname = "匿名用户";
        }

        // ==================== 4. 创建 gRPC Channel 和 Stub ====================
        // Channel 表示到服务器的连接（可复用）
        // Stub 是服务代理，通过它调用远程方法
        auto channel = grpc::CreateChannel(
            server_address,
            grpc::InsecureChannelCredentials());  // 明文传输

        std::unique_ptr<ChatService::Stub> stub = ChatService::NewStub(channel);

        // ==================== 5. 建立双向流 ====================
        // stub->Chat() 返回 ClientReaderWriter 指针
        // 通过它可以同时 Read()（接收服务端消息）和 Write()（发送消息给服务端）
        ClientContext context;
        std::shared_ptr<ClientReaderWriter<ChatMessage, ChatMessage>> stream(
            stub->Chat(&context));

        std::cout << "正在连接服务器 " << server_address << " ..." << std::endl;

        // ==================== 6. 发送 JOIN 消息 ====================
        // 连接建立后首先发送 JOIN 消息，告知服务器用户昵称
        ChatMessage join_msg;
        join_msg.set_sender(nickname);
        join_msg.set_content(nickname + " 上线了");
        join_msg.set_msg_type("JOIN");
        join_msg.set_timestamp(nowMillis());

        if (!stream->Write(join_msg)) {
            throw std::runtime_error("发送 JOIN 消息失败，服务器可能已断开");
        }

        std::cout << std::endl;
        std::cout << color::GREEN << "已连接！输入消息开始聊天，输入 quit 退出。"
                  << color::RESET << std::endl;
        std::cout << std::endl;

        // ==================== 7. 启动接收线程 ====================
        // 接收线程负责持续读取服务端推送的消息并显示
        // 与主线程的发送操作并发执行，互不阻塞
        std::atomic<bool> stream_closed(false);  // 流是否已关闭（接收线程退出标志）

        std::thread receiver([&stream, &nickname, &stream_closed]() {
            ChatMessage msg;
            // Read() 阻塞直到收到一条消息
            // 返回 true 表示成功读取，false 表示流已结束（服务端关闭或网络断开）
            while (stream->Read(&msg)) {
                const std::string& type = msg.msg_type();

                if (type == "SYSTEM") {
                    // 系统消息：青色显示（如加入/离开通知、欢迎消息）
                    std::cout << std::endl
                              << color::CYAN
                              << "[系统] " << msg.content()
                              << color::RESET
                              << std::endl;
                } else if (type == "TEXT") {
                    // 聊天消息：根据发送者选择颜色
                    if (msg.sender() == nickname) {
                        // 自己的消息：绿色
                        std::cout << std::endl
                                  << color::GREEN
                                  << "[" << FormatTimestamp(msg.timestamp()) << "] "
                                  << color::BOLD << msg.sender() << color::RESET
                                  << color::GREEN << ": " << msg.content()
                                  << color::RESET
                                  << std::endl;
                    } else {
                        // 其他用户的消息：黄色
                        std::cout << std::endl
                                  << color::YELLOW
                                  << "[" << FormatTimestamp(msg.timestamp()) << "] "
                                  << color::BOLD << msg.sender() << color::RESET
                                  << color::YELLOW << ": " << msg.content()
                                  << color::RESET
                                  << std::endl;
                    }
                } else if (type == "LEAVE") {
                    // 其他用户的离开消息
                    std::cout << std::endl
                              << color::CYAN
                              << "[离开] " << msg.sender() << " 离开了聊天室"
                              << color::RESET
                              << std::endl;
                }
            }

            // Read 返回 false，流已关闭
            stream_closed.store(true);
            std::cout << std::endl
                      << color::CYAN
                      << "[系统] 与服务器的连接已断开"
                      << color::RESET
                      << std::endl;
        });

        // ==================== 8. 发送循环（主线程） ====================
        // 主线程负责读取用户输入并发送给服务器
        // 输入 "quit" 时退出循环
        std::string input;
        while (!stream_closed.load()) {
            // 显示输入提示符
            std::cout << color::BOLD << "> " << color::RESET;
            std::cout.flush();

            if (!std::getline(std::cin, input)) {
                // stdin 已关闭（如 Ctrl+D / Ctrl+Z）
                break;
            }

            // 检查是否要退出
            if (input == "quit" || input == "QUIT" || input == "exit") {
                // 发送 LEAVE 消息通知服务器
                ChatMessage leave_msg;
                leave_msg.set_sender(nickname);
                leave_msg.set_content(nickname + " 下线了");
                leave_msg.set_msg_type("LEAVE");
                leave_msg.set_timestamp(nowMillis());
                stream->Write(leave_msg);

                // 通知服务器本端写入完成（半关闭写方向）
                stream->WritesDone();
                std::cout << color::CYAN << "正在断开连接..." << color::RESET << std::endl;
                break;
            }

            // 忽略空消息
            if (input.empty()) {
                continue;
            }

            // 构造并发送 TEXT 聊天消息
            ChatMessage text_msg;
            text_msg.set_sender(nickname);
            text_msg.set_content(input);
            text_msg.set_msg_type("TEXT");
            text_msg.set_timestamp(nowMillis());

            if (!stream->Write(text_msg)) {
                std::cerr << color::CYAN << "[错误] 消息发送失败，连接可能已断开"
                          << color::RESET << std::endl;
                break;
            }
        }

        // ==================== 9. 等待接收线程结束 ====================
        // 如果是服务器主动断开（stream_closed=true），需要确保 WritesDone 被调用
        if (!stream_closed.load()) {
            // 用户主动退出，已经调用了 WritesDone()
            // 接收线程会在服务端关闭流后自动退出
        } else {
            // 服务器主动断开，确保写方向也关闭
            stream->WritesDone();
        }

        // 等待接收线程退出（设置超时避免无限等待）
        if (receiver.joinable()) {
            receiver.join();
        }

        // ==================== 10. 获取 RPC 最终状态 ====================
        Status status = stream->Finish();
        if (!status.ok()) {
            std::cout << color::CYAN
                      << "[系统] RPC 结束，状态码: " << status.error_code()
                      << "，消息: " << status.error_message()
                      << color::RESET << std::endl;
        }
    }
    catch (const std::exception& e) {
        std::cerr << color::CYAN << "[错误] 客户端异常: " << e.what()
                  << color::RESET << std::endl;
    }

    // Windows 控制台程序：等待用户按回车键后再退出，防止窗口闪退
    std::cout << std::endl;
    std::cout << "按回车键退出..." << std::endl;
    std::cin.get();
    return 0;
}
