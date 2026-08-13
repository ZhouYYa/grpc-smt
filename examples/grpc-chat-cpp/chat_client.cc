// =============================================================================
// chat_client.cc - gRPC 双向流式聊天客户端 (C++)
// =============================================================================
// 功能: 连接到服务端, 通过双向流式 RPC 与服务端互相对话。
//
// gRPC C++ 客户端双向流式 RPC 核心 API:
//   - 创建 stub: ChatService::Stub(std::shared_ptr<Channel>)
//   - 打开流:   auto stream = stub->Chat(&context)  // 返回 ClientReaderWriter
//   - 发送:     stream->Write(msg)       // 写一条消息到流
//   - 接收:     stream->Read(&msg)       // 阻塞读一条消息 (false 表示服务端结束)
//   - 结束发送: stream->WritesDone()     // 通知服务端: 我不再发送了
//   - 结束流:   stream->Finish()         // 获取最终状态, 关闭流
//
// 编译: 见 CMakeLists.txt
// 运行: chat_client.exe [服务端地址(默认127.0.0.1:50051)]
// =============================================================================

#include <iostream>
#include <string>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <queue>
#include <chrono>
#include <iomanip>
#include <sstream>

#include <grpcpp/grpcpp.h>
#include "chat.grpc.pb.h"   // 由 protoc + grpc_cpp_plugin 生成

using grpc::Channel;
using grpc::ClientContext;
using grpc::ClientReaderWriter;   // 客户端双向流的核心类型
using grpc::Status;
using chat::ChatService;
using chat::ChatMessage;

// 工具函数: 获取当前时间字符串 (HH:MM:SS)
static std::string NowString() {
    auto now = std::chrono::system_clock::now();
    auto t = std::chrono::system_clock::to_time_t(now);
    std::tm tm{};
#ifdef _WIN32
    localtime_s(&tm, &t);
#else
    localtime_r(&t, &tm);
#endif
    std::ostringstream oss;
    oss << std::put_time(&tm, "%H:%M:%S");
    return oss.str();
}

// =============================================================================
// RunChat - 客户端对话主逻辑
// =============================================================================
// 流程:
//   1. 建立 Channel (HTTP/2 连接) 和 Stub (调用代理)
//   2. 调用 stub->Chat() 打开双向流
//   3. 启动读线程 (持续 Read) + 写线程 (从队列取消息 Write)
//   4. 主线程读 stdin, 放入队列
//   5. 任一方 quit -> WritesDone + Finish 关闭流
// =============================================================================
void RunChat(const std::string& target, const std::string& client_name) {
    // --- 1. 创建 Channel 和 Stub ---
    // grpc::CreateChannel: 建立到服务端的 HTTP/2 连接 (惰性连接, 首次 RPC 时真正建立)
    // InsecureChannelCredentials: 不使用 TLS (明文, 仅用于本地测试)
    auto channel = grpc::CreateChannel(target, grpc::InsecureChannelCredentials());

    // Stub: 由代码生成器提供的远程调用代理, 封装了网络细节
    // 调用 stub 的方法就像调用本地函数, 实际通过 gRPC 跨进程通信
    auto stub = ChatService::NewStub(channel);

    // --- 2. 打开双向流 ---
    // ClientContext: 携带请求元数据 (metadata)、超时、取消信号等
    // stub->Chat() 立即返回一个 ClientReaderWriter 智能指针, 代表一条活跃的流
    ClientContext context;
    // 可选: 设置超时 (防止永久阻塞)
    context.set_deadline(std::chrono::system_clock::now()
                         + std::chrono::hours(1));

    std::shared_ptr<ClientReaderWriter<ChatMessage, ChatMessage>> stream(
        stub->Chat(&context));

    // --- 同步机制 ---
    std::queue<ChatMessage> send_queue;
    std::mutex mtx;
    std::condition_variable cv;
    bool finished = false;

    // ===================== 线程1: 接收服务端消息 =====================
    std::thread reader([&]() {
        ChatMessage msg;
        // Read() 阻塞直到读到一条消息; 返回 false 表示服务端已 WritesDone
        while (stream->Read(&msg)) {
            std::cout << "\r[" << msg.timestamp() << "] " << msg.sender()
                      << ": " << msg.content() << "\n";
            std::cout << "[" << client_name << "] > " << std::flush;

            if (msg.content() == "quit") {
                std::cout << "\n[系统] 服务端已退出对话。\n";
                {
                    std::lock_guard<std::mutex> lk(mtx);
                    finished = true;
                }
                cv.notify_one();
                return;
            }
        }
        // Read 返回 false: 服务端关闭了流
        std::cout << "\n[系统] 服务端已关闭连接。\n";
        {
            std::lock_guard<std::mutex> lk(mtx);
            finished = true;
        }
        cv.notify_one();
    });

    // ===================== 线程2: 向服务端发送消息 =====================
    std::thread writer([&]() {
        while (true) {
            ChatMessage to_send;
            {
                std::unique_lock<std::mutex> lk(mtx);
                cv.wait(lk, [&] { return finished || !send_queue.empty(); });
                if (send_queue.empty()) {
                    if (finished) break;
                    continue;
                }
                to_send = std::move(send_queue.front());
                send_queue.pop();
            }
            // Write() 把消息通过 HTTP/2 流发送给服务端
            if (!stream->Write(to_send)) {
                std::cerr << "[错误] 发送消息失败\n";
                break;
            }
            // 如果发送的是 quit, 通知服务端不再有消息
            if (to_send.content() == "quit") {
                stream->WritesDone();   // 半关闭: 告诉服务端客户端发送完毕
                break;
            }
        }
    });

    // ===================== 主线程: 读取键盘输入 =====================
    std::string line;
    while (true) {
        std::cout << "[" << client_name << "] > " << std::flush;
        if (!std::getline(std::cin, line)) {
            break;
        }
        if (line == "quit") {
            std::cout << "[系统] 正在退出...\n";
            ChatMessage msg;
            msg.set_sender(client_name);
            msg.set_content("quit");
            msg.set_timestamp(NowString());
            {
                std::lock_guard<std::mutex> lk(mtx);
                send_queue.push(msg);
                finished = true;
            }
            cv.notify_one();
            break;
        }
        if (!line.empty()) {
            ChatMessage msg;
            msg.set_sender(client_name);
            msg.set_content(line);
            msg.set_timestamp(NowString());
            {
                std::lock_guard<std::mutex> lk(mtx);
                send_queue.push(msg);
            }
            cv.notify_one();
        }
    }

    // 等待工作线程结束
    reader.join();
    writer.join();

    // Finish(): 获取 RPC 最终状态, 释放流资源
    // 必须在所有读写操作结束后调用
    Status status = stream->Finish();
    if (!status.ok()) {
        std::cerr << "[RPC 结束状态] " << status.error_code()
                  << ": " << status.error_message() << "\n";
    }
}

// =============================================================================
// main
// =============================================================================
int main(int argc, char* argv[]) {
    std::string target("127.0.0.1:50051");
    if (argc > 1) {
        target = argv[1];
    }
    std::string client_name = "Client";

    std::cout << "==================================================\n"
              << "  gRPC 聊天客户端 (C++)\n"
              << "  连接地址: " << target << "\n"
              << "  本机名称: " << client_name << "\n"
              << "  输入 'quit' 退出对话\n"
              << "==================================================\n";

    RunChat(target, client_name);
    std::cout << "客户端已断开连接。\n";
    return 0;
}
