// =============================================================================
// sync_server.cc - gRPC 同步服务端（用于性能对比）
// =============================================================================
// 同步 API：每个 RPC 阻塞一个线程
// gRPC 内部维护一个线程池，每个并发 RPC 占用一个线程
// 当并发数很高时（如 1000+），线程切换开销成为瓶颈
//
// 对比异步 API：异步 API 用 N 个固定线程处理数千并发，无切换开销
// =============================================================================

#include <grpcpp/grpcpp.h>
#include <iostream>
#include <memory>
#include <string>

#include "console_util.hpp"
#include "echo.grpc.pb.h"

#define MAX_RECV_MSG_SIZE 16 * 1024 * 1024
#define MAX_SEND_MSG_SIZE 16 * 1024 * 1024

using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::Status;
using echo::EchoService;
using echo::EchoRequest;
using echo::EchoResponse;
using echo::BatchRequest;
using echo::BatchResponse;

class EchoServiceImpl final : public EchoService::Service {
    Status Echo(ServerContext* ctx, const EchoRequest* req, EchoResponse* resp) override {
        resp->set_message(req->message());
        resp->set_timestamp(req->timestamp());
        return Status::OK;
    }

    Status BatchEcho(ServerContext* ctx, const BatchRequest* req, BatchResponse* resp) override {
        for (const auto& item : req->items()) {
            auto* r = resp->add_items();
            r->set_message(item.message());
            r->set_timestamp(item.timestamp());
        }
        return Status::OK;
    }
};

int main(int argc, char* argv[]) {
    SetConsoleUtf8();  // 设置终端为 UTF-8，防止中文乱码

    try {
        uint16_t port = 50051;  // 与 async_server 统一端口
        if (argc > 1) port = static_cast<uint16_t>(std::atoi(argv[1]));

        EchoServiceImpl service;
        ServerBuilder builder;
        builder.AddListeningPort("0.0.0.0:" + std::to_string(port),
                                 grpc::InsecureServerCredentials());
        builder.RegisterService(&service);
        builder.SetMaxReceiveMessageSize(MAX_RECV_MSG_SIZE);
        builder.SetMaxSendMessageSize(MAX_SEND_MSG_SIZE);

        auto server = builder.BuildAndStart();
        std::cout << "同步服务器已启动，端口: " << port << "\n";
        std::cout << "按 Ctrl+C 退出\n";
        server->Wait();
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
