// =============================================================================
// chat_server.cc - gRPC 双向流式聊天服务端 (C++)
// =============================================================================
// 功能: 实现两个进程互相对话。服务端接收客户端的消息流, 同时返回消息流,
//       双方均可随时收发, 直到任一方输入 "quit"。
//
// gRPC C++ 双向流式 RPC 核心 API:
//   - 服务端实现: ChatService::Service::Chat(...)
//       参数 ServerReaderWriter<ChatMessage, ChatMessage>* stream
//       stream->Read(&msg)   : 阻塞读取一条客户端消息 (返回 false 表示客户端结束)
//       stream->Write(msg)   : 向客户端发送一条消息
//   - 并发模型: 由于 Read/Write 都会阻塞, 需要两个线程分别负责读和写
//
// 编译: 见 CMakeLists.txt
// 运行: chat_server.exe [端口号(默认50051)]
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

using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::ServerReaderWriter;   // 双向流的核心类型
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
// ChatServicer - 服务逻辑实现
// =============================================================================
// 继承自生成的 ChatService::Service (在 chat.grpc.pb.h 中定义)
// 每个 RPC 方法对应一个虚函数, 这里重写 Chat 方法
// =============================================================================
class ChatServicer final : public ChatService::Service {
public:
    explicit ChatServicer(const std::string& name) : server_name_(name) {}

    // ---------------------------------------------------------------------------
    // Chat - 双向流式 RPC 方法
    // ---------------------------------------------------------------------------
    // request_iterator 角色: stream 既是"读端"也是"写端"
    //   - stream->Read(&msg)  : 读取客户端发来的消息
    //   - stream->Write(msg)  : 向客户端发送消息
    // 返回 Status::OK 表示 RPC 正常结束
    // ---------------------------------------------------------------------------
    Status Chat(ServerContext* context,
                ServerReaderWriter<ChatMessage, ChatMessage>* stream) override {
        std::cout << "\n[系统] 客户端已连接, 可以开始对话了 (输入 quit 退出)\n";

        // --- 同步机制: 主线程(键盘输入) -> 发送队列 -> 写线程 ---
        std::queue<ChatMessage> send_queue;     // 待发送消息队列
        std::mutex mtx;
        std::condition_variable cv;
        bool finished = false;                  // 对话结束标志

        // ===================== 线程1: 接收客户端消息 =====================
        // 持续调用 stream->Read(), 直到返回 false (客户端关闭流) 或收到 quit
        std::thread reader([&]() {
            ChatMessage msg;
            // Read() 阻塞直到读到一条消息; 返回 false 表示对端已 WritesDone / 断开
            while (stream->Read(&msg)) {
                std::cout << "\r[" << msg.timestamp() << "] " << msg.sender()
                          << ": " << msg.content() << "\n";
                std::cout << "[" << server_name_ << "] > " << std::flush;

                if (msg.content() == "quit") {
                    std::cout << "\n[系统] 对方已退出对话。\n";
                    {
                        std::lock_guard<std::mutex> lk(mtx);
                        finished = true;
                    }
                    cv.notify_one();   // 唤醒写线程退出
                    return;
                }
            }
            // Read 返回 false: 客户端主动断开
            std::cout << "\n[系统] 客户端断开连接。\n";
            {
                std::lock_guard<std::mutex> lk(mtx);
                finished = true;
            }
            cv.notify_one();
        });

        // ===================== 线程2: 向客户端发送消息 =====================
        // 从队列取出消息, 调用 stream->Write() 发送
        std::thread writer([&]() {
            while (true) {
                ChatMessage to_send;
                {
                    std::unique_lock<std::mutex> lk(mtx);
                    // 等待: 队列非空 或 对话结束
                    cv.wait(lk, [&] { return finished || !send_queue.empty(); });
                    if (send_queue.empty()) {
                        // 队列为空且 finished -> 退出
                        if (finished) return;
                        continue;
                    }
                    to_send = std::move(send_queue.front());
                    send_queue.pop();
                }
                // Write() 将消息通过 HTTP/2 流发送给客户端
                if (!stream->Write(to_send)) {
                    std::cerr << "[错误] 发送消息失败, 连接可能已断开\n";
                    return;
                }
            }
        });

        // ===================== 主线程: 读取键盘输入 =====================
        // 主线程负责读取 stdin, 把消息放入队列, 由写线程发送
        std::string line;
        while (true) {
            std::cout << "[" << server_name_ << "] > " << std::flush;
            if (!std::getline(std::cin, line)) {
                // stdin 结束 (如管道关闭)
                break;
            }
            if (line == "quit") {
                std::cout << "[系统] 正在退出...\n";
                // 把 quit 发给对方, 然后结束
                ChatMessage msg;
                msg.set_sender(server_name_);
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
                msg.set_sender(server_name_);
                msg.set_content(line);
                msg.set_timestamp(NowString());
                {
                    std::lock_guard<std::mutex> lk(mtx);
                    send_queue.push(msg);
                }
                cv.notify_one();
            }
        }

        // 等待两个工作线程结束
        reader.join();
        writer.join();
        return Status::OK;
    }

private:
    std::string server_name_;
};

// =============================================================================
// main - 启动 gRPC 服务器
// =============================================================================
int main(int argc, char* argv[]) {
    std::string server_address("0.0.0.0:50051");
    if (argc > 1) {
        server_address = std::string("0.0.0.0:") + argv[1];
    }
    std::string server_name = "Server";

    // 创建服务实现对象
    ChatServicer service(server_name);

    // ServerBuilder: 流式 API 构建 gRPC 服务器
    //   1. AddListeningPort : 绑定地址端口
    //   2. RegisterService  : 注册服务
    //   3. BuildAndStart    : 构建并启动
    ServerBuilder builder;
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());

    // 注册服务: 把 ChatServicer 暴露给客户端调用
    builder.RegisterService(&service);

    // 可选: 设置接收消息大小上限 (默认较小, 长消息可能被截断)
    builder.SetMaxReceiveMessageSize(4 * 1024 * 1024);  // 4 MB

    // 构建并启动服务器 (阻塞当前线程, 直到 server->Shutdown 被调用)
    std::unique_ptr<Server> server(builder.BuildAndStart());
    if (!server) {
        std::cerr << "[错误] 服务器启动失败, 请检查端口是否被占用: "
                  << server_address << "\n";
        return 1;
    }

    std::cout << "==================================================\n"
              << "  gRPC 聊天服务端已启动 (C++)\n"
              << "  监听地址: " << server_address << "\n"
              << "  本机名称: " << server_name << "\n"
              << "  输入 'quit' 退出对话\n"
              << "==================================================\n"
              << "等待客户端连接...\n";

    // Wait() 阻塞直到收到关闭信号 (这里一直等待, 由进程退出时自动清理)
    server->Wait();
    return 0;
}
