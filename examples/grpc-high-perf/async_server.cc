// =============================================================================
// async_server.cc - gRPC 异步服务端（CompletionQueue + 线程池）
// =============================================================================
// 架构：
//   1. 使用 AsyncService + ServerCompletionQueue 实现非阻塞 RPC
//   2. N 个工作线程共享同一个 CompletionQueue，调用 Next() 轮询事件
//   3. 每个并发 RPC 由一个 CallData 对象管理状态机
//
// 异步 RPC 状态机（CallData）：
//   CREATE  -> 注册到 CompletionQueue，等待客户端请求
//   PROCESS -> 收到请求，处理业务逻辑，发送响应
//   FINISH  -> 响应发送完毕，清理资源
//
// 运行: async_server [端口(默认50051)] [线程数(默认CPU核心数)]
// =============================================================================

#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "thread_pool.hpp"
#include "console_util.hpp"
#include "echo.grpc.pb.h"

using grpc::Server;
using grpc::ServerAsyncResponseWriter;
using grpc::ServerBuilder;
using grpc::ServerCompletionQueue;
using grpc::ServerContext;
using grpc::Status;
using echo::EchoService;
using echo::EchoRequest;
using echo::EchoResponse;
using echo::BatchRequest;
using echo::BatchResponse;

// 统计计数器（原子操作，线程安全）
static std::atomic<long long> g_total_requests{0};
static std::atomic<long long> g_total_batch_requests{0};

// =============================================================================
// CallData 基类
// =============================================================================
class CallData {
public:
    virtual ~CallData() = default;
    virtual void Proceed(bool ok) = 0;
};

// =============================================================================
// EchoCallData - Unary Echo RPC 的异步处理器
// =============================================================================
// 严格遵循 gRPC 官方 async server 模式:
//   1. 构造时设置 status_ = CREATE, 然后调用 Proceed()
//   2. Proceed() 在 CREATE 状态设置 status_ = PROCESS, 然后调用 RequestEcho
//   3. Proceed() 在 PROCESS 状态创建新 CallData, 处理请求, 设置 status_ = FINISH, 调用 Finish
//   4. Proceed() 在 FINISH 状态 delete this
// =============================================================================
class EchoCallData : public CallData {
public:
    EchoCallData(EchoService::AsyncService* service,
                 ServerCompletionQueue* cq)
        : service_(service), cq_(cq),
          responder_(&ctx_), status_(CREATE) {
        Proceed(true);
    }

    void Proceed(bool ok) override {
        if (status_ == CREATE) {
            // 先切换状态，再注册请求
            status_ = PROCESS;
            // 注册：告诉 gRPC "准备好接收下一个 Echo 请求"
            // this 作为 tag，当请求到达时 cq->Next() 会返回这个 tag
            service_->RequestEcho(&ctx_, &request_, &responder_, cq_, cq_, this);
        } else if (status_ == PROCESS) {
            // 收到客户端请求！
            // 第一步：立即创建新的 CallData 接管下一个请求
            new EchoCallData(service_, cq_);

            // 第二步：处理业务逻辑（Echo = 原样返回）
            g_total_requests.fetch_add(1, std::memory_order_relaxed);
            response_.set_message(request_.message());
            response_.set_timestamp(request_.timestamp());

            // 第三步：先切换状态，再发送响应
            status_ = FINISH;
            responder_.Finish(response_, Status::OK, this);
        } else {
            // FINISH 状态：响应已发送完毕，清理资源
            delete this;
        }
    }

private:
    EchoService::AsyncService*             service_;
    ServerCompletionQueue*                 cq_;
    ServerContext                          ctx_;
    EchoRequest                            request_;
    EchoResponse                           response_;
    ServerAsyncResponseWriter<EchoResponse> responder_;
    enum CallStatus { CREATE, PROCESS, FINISH };
    CallStatus                             status_;
};

// =============================================================================
// BatchEchoCallData - 批量 Echo RPC 的异步处理器
// =============================================================================
class BatchEchoCallData : public CallData {
public:
    BatchEchoCallData(EchoService::AsyncService* service,
                      ServerCompletionQueue* cq)
        : service_(service), cq_(cq),
          responder_(&ctx_), status_(CREATE) {
        Proceed(true);
    }

    void Proceed(bool ok) override {
        if (status_ == CREATE) {
            status_ = PROCESS;
            service_->RequestBatchEcho(&ctx_, &request_, &responder_, cq_, cq_, this);
        } else if (status_ == PROCESS) {
            new BatchEchoCallData(service_, cq_);

            g_total_batch_requests.fetch_add(1, std::memory_order_relaxed);
            g_total_requests.fetch_add(request_.items_size(), std::memory_order_relaxed);

            for (const auto& item : request_.items()) {
                auto* resp = response_.add_items();
                resp->set_message(item.message());
                resp->set_timestamp(item.timestamp());
            }

            status_ = FINISH;
            responder_.Finish(response_, Status::OK, this);
        } else {
            delete this;
        }
    }

private:
    EchoService::AsyncService*                   service_;
    ServerCompletionQueue*                       cq_;
    ServerContext                                ctx_;
    BatchRequest                                 request_;
    BatchResponse                                response_;
    ServerAsyncResponseWriter<BatchResponse>     responder_;
    enum CallStatus { CREATE, PROCESS, FINISH };
    CallStatus                                   status_;
};

// =============================================================================
// RunServer - 启动异步服务器
// =============================================================================
void RunServer(uint16_t port, size_t num_threads) {
    std::string address = "0.0.0.0:" + std::to_string(port);
    EchoService::AsyncService service;

    ServerBuilder builder;
    builder.AddListeningPort(address, grpc::InsecureServerCredentials());
    builder.RegisterService(&service);
    builder.SetMaxReceiveMessageSize(16 * 1024 * 1024);
    builder.SetMaxSendMessageSize(16 * 1024 * 1024);

    auto cq = builder.AddCompletionQueue();

    auto server = builder.BuildAndStart();
    std::cout << "==================================================\n"
              << "  gRPC 异步服务器已启动\n"
              << "  监听地址: " << address << "\n"
              << "  工作线程: " << num_threads << "\n"
              << "  模式: Async (CompletionQueue + ThreadPool)\n"
              << "==================================================\n"
              << "按 Ctrl+C 退出\n" << std::endl;

    // 创建初始 CallData，注册到 CompletionQueue
    new EchoCallData(&service, cq.get());
    new BatchEchoCallData(&service, cq.get());

    // 工作线程池：每个线程循环调用 cq->Next() 获取事件
    // 多个线程可同时调用同一个 cq->Next()，gRPC 保证每个事件只投递给一个线程
    ThreadPool pool(num_threads);
    std::vector<std::future<void>> futures;

    for (size_t i = 0; i < num_threads; ++i) {
        futures.push_back(pool.submit([&]() {
            void* tag;
            bool ok;
            while (cq->Next(&tag, &ok)) {
                static_cast<CallData*>(tag)->Proceed(ok);
            }
        }));
    }

    // 等待服务器关闭
    server->Wait();

    // 关闭 CompletionQueue
    cq->Shutdown();

    // 排空 CompletionQueue 中剩余的事件
    void* tag;
    bool ok;
    while (cq->Next(&tag, &ok)) {
        static_cast<CallData*>(tag)->Proceed(false);
    }

    std::cout << "\n服务器关闭。\n"
              << "总请求数: " << g_total_requests.load() << "\n"
              << "总批量请求数: " << g_total_batch_requests.load() << "\n";
}

int main(int argc, char* argv[]) {
    SetConsoleUtf8();  // 设置终端为 UTF-8，防止中文乱码

    try {
        uint16_t port = 50051;
        size_t num_threads = std::thread::hardware_concurrency();
        if (num_threads == 0) num_threads = 4;

        if (argc > 1) port = static_cast<uint16_t>(std::atoi(argv[1]));
        if (argc > 2) num_threads = static_cast<size_t>(std::atoi(argv[2]));

        RunServer(port, num_threads);
    } catch (const std::exception& e) {
        std::cerr << "服务器异常: " << e.what() << "\n";
        std::cerr << "可能原因：端口被占用，请检查是否有其他程序正在使用 50051 端口\n";
    } catch (...) {
        std::cerr << "未知异常\n";
    }

    std::cout << "按回车键退出...";
    std::cin.get();
    return 0;
}
