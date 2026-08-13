// =============================================================================
// bidi_chat_server.cc - gRPC 双向流式 RPC 示例：实时聊天服务器
// =============================================================================
// 功能演示：
//   1. 双向流式 RPC (Bidirectional Streaming)：客户端和服务端通过同一条流
//      同时收发消息，实现真正的全双工实时通信
//   2. 使用 ServerReaderWriter<ChatMessage, ChatMessage> 同时读写同一条流
//   3. 维护在线用户列表，用 mutex 保证线程安全
//   4. 收到消息后广播给所有在线用户（发布-订阅模式）
//   5. 用户加入/离开时自动发送 SYSTEM 系统通知
//   6. 使用自定义线程池为每个客户端分配独立的写入线程
//
// 架构说明：
//
//   客户端 A ──┐                    ┌── 写线程 A ──→ 客户端 A
//              │                    │
//   客户端 B ──┼── Read 循环 ──→ 广播 ──┼── 写线程 B ──→ 客户端 B
//              │   (gRPC 线程)       │
//   客户端 C ──┘                    └── 写线程 C ──→ 客户端 C
//
//   每个客户端连接产生两个线程：
//     - gRPC 内置线程：执行 Chat() 方法，循环 Read() 读取客户端消息
//     - 自定义线程池线程：执行 writerLoop()，从消息队列取消息并 Write() 发送
//
//   为什么需要独立的写线程？
//     gRPC 同步 API 的 ServerReaderWriter 允许同一条流上并发 Read 和 Write
//     （分别在不同线程调用），但 Write 操作可能阻塞（如客户端接收慢）。
//     如果在 Read 循环中直接调用其他客户端的 Write，一个慢客户端会阻塞
//     所有消息的广播。使用独立写线程 + 每客户端消息队列（生产者-消费者模式）
//     可以让各客户端的发送互不阻塞。
//
// 监听端口：50055
//
// 编译运行：
//   cmake --build build --config Release --target bidi_chat_server
//   .\build\bidi_chat\Release\bidi_chat_server.exe
// =============================================================================

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <iostream>
#include <memory>
#include <mutex>
#include <queue>
#include <string>
#include <vector>

#include <grpcpp/grpcpp.h>

#include "bidi_chat.grpc.pb.h"   // 由 proto 生成的头文件
#include "thread_pool.hpp"        // 共享线程池（上级目录）
#include "console_util.hpp"       // 共享终端 UTF-8 工具（上级目录）

using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::ServerReaderWriter;
using grpc::Status;
using bidi_chat::ChatMessage;
using bidi_chat::ChatService;

// 服务端监听端口
static const std::string SERVER_ADDRESS = "0.0.0.0:50055";

// =============================================================================
// ChatClient - 在线客户端信息
// =============================================================================
// 每个连接到聊天服务器的客户端对应一个 ChatClient 实例。
// 使用 shared_ptr 管理，确保在广播过程中即使客户端断开也不会悬空指针。
//
// 核心设计：生产者-消费者模式
//   - 生产者：Chat() 的 Read 循环读取消息后，调用 broadcast() 将消息推入
//             所有在线客户端的 msg_queue
//   - 消费者：writerLoop() 线程不断从 msg_queue 取消息，通过 stream->Write()
//             发送给对应客户端
//
// 线程安全说明：
//   - msg_queue 由 queue_mtx 保护，queue_cv 用于通知有新消息
//   - gRPC 的 ServerReaderWriter 支持在不同线程同时调用 Read() 和 Write()
//     （Read 在 gRPC 线程，Write 在线程池的工作线程），二者互不干扰
// =============================================================================
struct ChatClient {
    // gRPC 双向流读写器指针（由 gRPC 框架管理生命周期，Chat() 方法返回后失效）
    ServerReaderWriter<ChatMessage, ChatMessage>* stream;

    // 用户昵称（由客户端 JOIN 消息中获取）
    std::string name;

    // 待发送消息队列（生产者推入，消费者写出）
    std::queue<ChatMessage> msg_queue;

    // 保护 msg_queue 的互斥锁
    std::mutex queue_mtx;

    // 通知写线程有新消息到达的条件变量
    std::condition_variable queue_cv;

    // 客户端是否仍在线（false 时写线程退出）
    std::atomic<bool> active{true};
};

// =============================================================================
// ChatServiceImpl - 聊天服务实现
// =============================================================================
// 继承自 ChatService::Service（由 proto 编译器生成的基类）
// 重写 Chat 方法实现双向流式聊天逻辑
//
// 成员变量说明：
//   - clients_      : 在线用户列表，存储 shared_ptr<ChatClient>
//   - clients_mtx_  : 保护 clients_ 的互斥锁（多个 gRPC 线程并发访问）
//   - pool_         : 线程池，为每个客户端分配一个写线程
//
// 析构顺序说明：
//   pool_ 在 clients_ 之后声明，析构时 pool_ 先析构（join 所有写线程），
//   此时 Chat() 方法可能还在运行（gRPC 线程），但服务器已 Shutdown，
//   Read() 会返回 false，Chat() 设置 active=false 并等待写线程退出。
//   实际使用中 main() 会先 Shutdown 服务器再析构 service。
// =============================================================================
class ChatServiceImpl final : public ChatService::Service {
public:
    // 构造函数：初始化线程池（16 个工作线程，支持 16 个并发客户端的写线程）
    explicit ChatServiceImpl(size_t pool_size = 16)
        : pool_(pool_size) {
        std::cout << "[服务器] 线程池已创建（" << pool_size << " 个工作线程）" << std::endl;
    }

    // -------------------------------------------------------------------------
    // Chat - 双向流式聊天 RPC 核心实现
    // -------------------------------------------------------------------------
    // 参数:
    //   context - gRPC 服务端上下文（可检测客户端是否取消、设置元数据等）
    //   stream  - ServerReaderWriter 指针，可通过 Read() 读 / Write() 写
    //
    // 工作流程：
    //   1. 等待客户端发送第一条 JOIN 消息，获取用户昵称
    //   2. 创建 ChatClient，加入在线用户列表
    //   3. 启动写线程（通过线程池），异步发送消息队列中的消息
    //   4. 广播 SYSTEM 消息通知所有人 "XX 加入了聊天室"
    //   5. 进入 Read 循环：读取客户端消息 → 广播给所有在线用户
    //   6. 客户端断开（Read 返回 false）时，停止写线程，移出用户列表
    //   7. 广播 SYSTEM 消息通知所有人 "XX 离开了聊天室"
    //
    // 返回:
    //   Status::OK - 正常结束（客户端断开或服务器关闭）
    // -------------------------------------------------------------------------
    Status Chat(ServerContext* context,
                ServerReaderWriter<ChatMessage, ChatMessage>* stream) override {

        // ==================== 1. 等待 JOIN 消息，获取昵称 ====================
        ChatMessage join_msg;
        // Read() 阻塞直到收到一条消息；返回 false 表示客户端已断开
        if (!stream->Read(&join_msg)) {
            std::cout << "[服务器] 客户端连接后立即断开" << std::endl;
            return Status::OK;
        }

        // 从 JOIN 消息中提取用户昵称
        std::string username = join_msg.sender();
        if (username.empty()) {
            username = "匿名用户";
        }

        std::cout << "[服务器] 用户 \"" << username << "\" 正在加入..." << std::endl;

        // ==================== 2. 创建客户端，加入在线列表 ====================
        auto client = std::make_shared<ChatClient>();
        client->stream = stream;
        client->name = username;
        client->active = true;

        {
            std::lock_guard<std::mutex> lock(clients_mtx_);
            clients_.push_back(client);
        }

        // ==================== 3. 启动写线程（线程池） ====================
        // 提交 writerLoop 到线程池，该线程负责从消息队列取消息并 Write 发送
        // 返回 future 用于在客户端断开时等待写线程安全退出
        auto writer_future = pool_.submit(
            [client]() { writerLoop(client); });

        // ==================== 4. 广播 JOIN 系统通知 ====================
        // 构造 SYSTEM 消息，通知所有在线用户有人加入
        ChatMessage sys_msg;
        sys_msg.set_sender("SYSTEM");
        sys_msg.set_content(username + " 加入了聊天室");
        sys_msg.set_msg_type("SYSTEM");
        sys_msg.set_timestamp(nowMillis());
        broadcast(sys_msg);

        // 给新用户发送欢迎消息
        ChatMessage welcome_msg;
        welcome_msg.set_sender("SYSTEM");
        welcome_msg.set_content("欢迎 " + username + "！输入消息开始聊天，输入 quit 退出。");
        welcome_msg.set_msg_type("SYSTEM");
        welcome_msg.set_timestamp(nowMillis());
        enqueueMessage(client, welcome_msg);

        std::cout << "[服务器] 用户 \"" << username << "\" 已加入，当前在线 "
                  << getClientCount() << " 人" << std::endl;

        // ==================== 5. Read 循环：读取并广播消息 ====================
        ChatMessage msg;
        // 持续读取客户端发来的消息，直到客户端断开（Read 返回 false）
        while (stream->Read(&msg)) {
            // 补全时间戳（如果客户端未设置）
            if (msg.timestamp() == 0) {
                msg.set_timestamp(nowMillis());
            }

            // 根据消息类型处理
            if (msg.msg_type() == "LEAVE") {
                // 客户端主动发送 LEAVE，记录日志后继续读取
                // （实际断开由 Read 返回 false 触发，这里仅记录）
                std::cout << "[服务器] 用户 \"" << username << "\" 发送 LEAVE 消息" << std::endl;
                // 广播 LEAVE 消息给其他用户
                broadcast(msg);
            } else if (msg.msg_type() == "TEXT") {
                // 普通聊天消息，广播给所有在线用户（包括发送者自己）
                broadcast(msg);
                std::cout << "[服务器] \"" << username << "\": " << msg.content() << std::endl;
            }
            // 其他类型的消息（如重复的 JOIN）忽略
        }

        // ==================== 6. 客户端断开，清理资源 ====================
        // Read 返回 false，表示客户端已断开连接（主动关闭或网络异常）

        // 6.1 设置 active=false，通知写线程停止
        client->active = false;
        queueNotifyAll(client);

        // 6.2 等待写线程安全退出（确保不会有 Write 在流关闭后调用）
        writer_future.wait();

        // 6.3 从在线用户列表中移除
        {
            std::lock_guard<std::mutex> lock(clients_mtx_);
            clients_.erase(
                std::remove_if(clients_.begin(), clients_.end(),
                    [&client](const std::shared_ptr<ChatClient>& c) {
                        return c.get() == client.get();
                    }),
                clients_.end());
        }

        // ==================== 7. 广播 LEAVE 系统通知 ====================
        ChatMessage leave_msg;
        leave_msg.set_sender("SYSTEM");
        leave_msg.set_content(username + " 离开了聊天室");
        leave_msg.set_msg_type("SYSTEM");
        leave_msg.set_timestamp(nowMillis());
        broadcast(leave_msg);

        std::cout << "[服务器] 用户 \"" << username << "\" 已离开，当前在线 "
                  << getClientCount() << " 人" << std::endl;

        return Status::OK;
    }

private:
    // -------------------------------------------------------------------------
    // writerLoop - 写线程主循环（在线程池的工作线程中执行）
    // -------------------------------------------------------------------------
    // 每个客户端分配一个写线程，负责从消息队列取消息并通过 stream->Write() 发送。
    //
    // 工作流程：
    //   1. 阻塞等待消息队列非空或 active=false
    //   2. 取出队首消息
    //   3. 调用 stream->Write() 发送给客户端
    //   4. Write 返回 false 表示流已断开，退出循环
    //   5. active=false 且队列为空时退出循环（确保剩余消息发送完毕）
    //
    // 注意：此函数运行在线程池的工作线程中，与 Chat() 的 Read 循环并发执行。
    //       gRPC 的 ServerReaderWriter 允许在不同线程同时调用 Read() 和 Write()。
    // -------------------------------------------------------------------------
    static void writerLoop(std::shared_ptr<ChatClient> client) {
        while (true) {
            ChatMessage msg;

            // ---- 取出消息（阻塞等待）----
            {
                std::unique_lock<std::mutex> lock(client->queue_mtx);
                // 等待条件：队列非空 或 客户端已断开
                client->queue_cv.wait(lock, [&client] {
                    return !client->active || !client->msg_queue.empty();
                });

                // 客户端已断开且队列已空 -> 退出写线程
                if (!client->active && client->msg_queue.empty()) {
                    break;
                }

                // 取出队首消息（如果队列非空）
                if (!client->msg_queue.empty()) {
                    msg = std::move(client->msg_queue.front());
                    client->msg_queue.pop();
                } else {
                    // active=true 但队列为空（虚假唤醒），继续等待
                    continue;
                }
            }  // 释放锁，在锁外执行 Write（避免长时间持锁）

            // ---- 发送消息 ----
            // Write() 返回 false 表示流已断开（客户端关闭或网络异常）
            if (!client->stream->Write(msg)) {
                break;  // 流已断开，退出写线程
            }
        }
    }

    // -------------------------------------------------------------------------
    // broadcast - 广播消息给所有在线用户
    // -------------------------------------------------------------------------
    // 将消息推入每个在线客户端的消息队列，由各自的写线程异步发送。
    //
    // 参数:
    //   msg - 要广播的 ChatMessage
    //
    // 线程安全：
    //   - 先锁定 clients_mtx_ 获取客户端列表快照
    //   - 对每个客户端锁定其 queue_mtx 推入消息
    //   - 不会阻塞其他客户端的 Read 循环（推入队列后立即返回）
    // -------------------------------------------------------------------------
    void broadcast(const ChatMessage& msg) {
        std::lock_guard<std::mutex> lock(clients_mtx_);
        for (auto& client : clients_) {
            enqueueMessage(client, msg);
        }
    }

    // -------------------------------------------------------------------------
    // enqueueMessage - 将消息推入指定客户端的消息队列
    // -------------------------------------------------------------------------
    static void enqueueMessage(std::shared_ptr<ChatClient>& client,
                               const ChatMessage& msg) {
        {
            std::lock_guard<std::mutex> lock(client->queue_mtx);
            client->msg_queue.push(msg);
        }
        // 唤醒该客户端的写线程
        client->queue_cv.notify_one();
    }

    // -------------------------------------------------------------------------
    // queueNotifyAll - 唤醒客户端的写线程（用于通知退出）
    // -------------------------------------------------------------------------
    static void queueNotifyAll(std::shared_ptr<ChatClient>& client) {
        std::lock_guard<std::mutex> lock(client->queue_mtx);
        client->queue_cv.notify_all();
    }

    // -------------------------------------------------------------------------
    // getClientCount - 获取当前在线用户数（线程安全）
    // -------------------------------------------------------------------------
    size_t getClientCount() {
        std::lock_guard<std::mutex> lock(clients_mtx_);
        return clients_.size();
    }

    // -------------------------------------------------------------------------
    // nowMillis - 获取当前 Unix 毫秒时间戳
    // -------------------------------------------------------------------------
    static int64_t nowMillis() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
    }

    // ========================== 成员变量 ==========================

    // 在线用户列表（shared_ptr 确保广播期间客户端对象不会被析构）
    std::vector<std::shared_ptr<ChatClient>> clients_;

    // 保护 clients_ 的互斥锁
    std::mutex clients_mtx_;

    // 线程池（为每个客户端分配一个写线程，处理并发连接的消息发送）
    ThreadPool pool_;
};

// =============================================================================
// main - 启动 gRPC 聊天服务器
// =============================================================================
int main() {
    // 设置 Windows 终端为 UTF-8 编码，确保中文正确显示
    SetConsoleUtf8();

    try {
        // ==================== 1. 创建服务实现 ====================
        // 构造时创建线程池（16 个工作线程，每个客户端占用一个写线程）
        ChatServiceImpl service(16);

        // ==================== 2. 构建 gRPC 服务器 ====================
        ServerBuilder builder;
        builder.AddListeningPort(SERVER_ADDRESS,              // 监听 0.0.0.0:50055
                                 grpc::InsecureServerCredentials());  // 明文传输（生产环境应使用 TLS）
        builder.RegisterService(&service);                    // 注册聊天服务

        // ==================== 3. 启动服务器 ====================
        std::unique_ptr<Server> server(builder.BuildAndStart());

        std::cout << "========================================"       << std::endl;
        std::cout << "  gRPC 双向流式聊天服务器已启动"                 << std::endl;
        std::cout << "  监听端口: " << SERVER_ADDRESS                  << std::endl;
        std::cout << "  RPC 模式: Bidirectional Streaming（双向流式）" << std::endl;
        std::cout << "========================================"       << std::endl;
        std::cout << std::endl;
        std::cout << "等待客户端连接..." << std::endl;
        std::cout << "按回车键停止服务器..." << std::endl;

        // 等待用户按回车键
        std::cin.get();

        // ==================== 4. 优雅关闭 ====================
        // Shutdown 会取消所有正在进行的 RPC，使 Read() 返回 false
        // 各 Chat() 方法随后清理资源并返回
        server->Shutdown();
        server->Wait();  // 等待所有 RPC 处理完成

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
