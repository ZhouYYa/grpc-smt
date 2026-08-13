// =============================================================================
// async_client.cc - gRPC 异步客户端（CompletionQueue + 线程池 + 基准测试）
// =============================================================================
// 功能：
//   1. 异步并发发送大量 RPC，测量吞吐量(QPS)和延迟
//   2. 支持两种模式：Unary 并发 和 Batch 批量
//   3. 与同步客户端对比性能差异
//
// 异步客户端原理（CompletionQueue 模式）：
//   1. 创建一个 CompletionQueue
//   2. 用 stub->AsyncEcho() 获取 ClientAsyncResponseReader
//   3. 调用 reader->Finish(&resp, &status, tag) 发起非阻塞 RPC
//   4. 工作线程调用 cq->Next() 轮询完成事件，tag 标识哪个 RPC 完成了
//
// 高性能原理：
//   - 单个 Channel 支持 HTTP/2 多路复用，可同时承载数千个并发 RPC
//   - 异步发送：发起 RPC 后不阻塞等待，继续发送下一个
//   - 线程池处理完成事件，避免单线程瓶颈
//
// 注意：gRPC C++ 有两套异步 API：
//   1. CompletionQueue API: stub->AsyncEcho(&ctx, req, &cq) -> reader->Finish()
//   2. Callback API: stub->async()->Echo(&ctx, req, &resp, reactor)
//   本文件使用 CompletionQueue API，更底层、可控性更强
//
// 运行:
//   async_client [地址(默认127.0.0.1:50051)] [总请求数(默认10000)] [并发数(默认100)]
//   async_client 127.0.0.1:50051 100000 200 batch   # 批量模式
// =============================================================================

#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "thread_pool.hpp"
#include "console_util.hpp"
#include "echo.grpc.pb.h"

using grpc::Channel;
using grpc::ClientAsyncResponseReader;
using grpc::ClientContext;
using grpc::CompletionQueue;
using grpc::Status;
using echo::EchoService;
using echo::EchoRequest;
using echo::EchoResponse;
using echo::BatchRequest;
using echo::BatchResponse;

using Clock = std::chrono::steady_clock;
using Milliseconds = std::chrono::milliseconds;

// =============================================================================
// AsyncRpcState - 单个异步 RPC 的状态
// =============================================================================
// 每个 RPC 的 context/request/response/status 都需要保持存活
// 直到 CompletionQueue 通知完成，所以用独立的结构体管理
//
// ClientContext 的 operator= 是私有的（不可拷贝不可赋值），
// 因此用 unique_ptr 持有，需要重置时重新分配新对象
// =============================================================================
struct AsyncRpcState {
    std::unique_ptr<ClientContext> context;  // unique_ptr 以支持重置
    EchoRequest    request;
    EchoResponse   response;
    Status         status;
    Clock::time_point send_time;  // 发送时间戳（用于延迟统计）

    AsyncRpcState() : context(std::make_unique<ClientContext>()) {}

    void reset() {
        // 重新分配 ClientContext（不能直接赋值）
        context = std::make_unique<ClientContext>();
        response.Clear();
        status = Status();
    }
};

// =============================================================================
// BatchRpcState - 批量异步 RPC 的状态
// =============================================================================
struct BatchRpcState {
    std::unique_ptr<ClientContext> context;
    BatchRequest   request;
    BatchResponse  response;
    Status         status;
    Clock::time_point send_time;

    BatchRpcState() : context(std::make_unique<ClientContext>()) {}

    void reset() {
        context = std::make_unique<ClientContext>();
        response.Clear();
        status = Status();
    }
};

// =============================================================================
// BenchmarkStats - 基准测试统计结果
// =============================================================================
struct BenchmarkStats {
    long long total_requests;    // 总请求数
    long long total_errors;      // 错误数
    double    total_seconds;     // 总耗时(秒)
    double    qps;               // 每秒查询数
    double    avg_latency_ms;    // 平均延迟(毫秒)
    double    min_latency_ms;    // 最小延迟
    double    max_latency_ms;    // 最大延迟
    double    p50_latency_ms;    // 中位数延迟
    double    p99_latency_ms;    // P99 延迟
};

// =============================================================================
// RunUnaryBenchmark - Unary 异步并发基准测试
// =============================================================================
// 流程：
//   1. 维持 inflight_limit 个并发 RPC 在途
//   2. 每完成一个 RPC，立即发送下一个，维持恒定并发
//   3. CompletionQueue 收集所有完成事件
//
// CompletionQueue 异步 Unary 调用流程：
//   auto reader = stub->AsyncEcho(&ctx, request, &cq);  // 创建 reader
//   reader->Finish(&resp, &status, tag);                // 发起 RPC，注册 tag
//   cq->Next(&got_tag, &ok);                            // 阻塞等待完成
//   // got_tag == tag, ok == true 表示 RPC 完成
// =============================================================================
BenchmarkStats RunUnaryBenchmark(EchoService::Stub* stub,
                                  int total_requests,
                                  int inflight_limit) {
    CompletionQueue cq;
    std::atomic<int> completed{0};
    std::atomic<int> errors{0};
    std::atomic<int> sent{0};

    // 延迟记录（预分配空间）
    std::vector<double> latencies;
    latencies.reserve(total_requests);
    std::mutex lat_mutex;

    // 预分配 inflight_limit 个状态对象，循环复用
    std::vector<std::unique_ptr<AsyncRpcState>> states;
    states.reserve(inflight_limit);
    for (int i = 0; i < inflight_limit; ++i) {
        states.push_back(std::make_unique<AsyncRpcState>());
    }

    // 发送单个 RPC（CompletionQueue 异步 API）
    auto send_one = [&](AsyncRpcState* state) {
        state->request.set_message("benchmark-" + std::to_string(sent.fetch_add(1)));
        state->request.set_timestamp(
            std::chrono::duration_cast<Milliseconds>(
                Clock::now().time_since_epoch()).count());
        state->send_time = Clock::now();

        // 1. 创建异步响应 reader（此时 RPC 尚未发送）
        auto reader = stub->AsyncEcho(state->context.get(), state->request, &cq);
        // 2. 调用 Finish 发起 RPC，注册 tag（state 指针作为 tag）
        //    当 RPC 完成时，cq->Next() 会返回这个 tag
        reader->Finish(&state->response, &state->status, state);
        // reader 在此销毁，但 gRPC 内部已持有必要状态，安全
    };

    // 处理完成事件
    auto on_complete = [&](AsyncRpcState* state, bool ok) {
        double latency_ms = std::chrono::duration<double, std::milli>(
            Clock::now() - state->send_time).count();

        if (ok && state->status.ok()) {
            {
                std::lock_guard<std::mutex> lk(lat_mutex);
                latencies.push_back(latency_ms);
            }
        } else {
            errors.fetch_add(1);
        }

        int done = completed.fetch_add(1) + 1;

        // 如果还有未发送的请求，复用这个 state 发送下一个
        if (done < total_requests && sent.load() < total_requests) {
            state->reset();  // 重置 context（用新对象替换）
            send_one(state);
        }
    };

    auto start = Clock::now();

    // 发送初始批次（inflight_limit 个并发）
    int initial = std::min(inflight_limit, total_requests);
    for (int i = 0; i < initial; ++i) {
        send_one(states[i].get());
    }

    // 工作线程轮询 CompletionQueue
    // 用一个线程专门处理完成事件（也可用线程池多线程轮询）
    std::thread poller([&]() {
        void* tag;
        bool ok;
        while (completed.load() < total_requests) {
            // Next 阻塞等待完成事件，返回 true 表示有事件
            if (cq.Next(&tag, &ok)) {
                on_complete(static_cast<AsyncRpcState*>(tag), ok);
            }
        }
    });

    poller.join();
    auto end = Clock::now();

    cq.Shutdown();
    // 排空队列（Shutdown 后可能还有残留事件）
    void* tag; bool ok;
    while (cq.Next(&tag, &ok)) {}

    // 计算统计
    double total_seconds = std::chrono::duration<double>(end - start).count();
    int success = completed.load() - errors.load();

    std::sort(latencies.begin(), latencies.end());

    BenchmarkStats stats{};
    stats.total_requests = total_requests;
    stats.total_errors = errors.load();
    stats.total_seconds = total_seconds;
    stats.qps = (success > 0) ? success / total_seconds : 0;
    stats.avg_latency_ms = (success > 0)
        ? std::accumulate(latencies.begin(), latencies.end(), 0.0) / success : 0;
    stats.min_latency_ms = latencies.empty() ? 0 : latencies.front();
    stats.max_latency_ms = latencies.empty() ? 0 : latencies.back();
    stats.p50_latency_ms = latencies.empty() ? 0 : latencies[latencies.size() / 2];
    stats.p99_latency_ms = latencies.empty() ? 0
        : latencies[static_cast<size_t>(latencies.size() * 0.99)];
    return stats;
}

// =============================================================================
// RunBatchBenchmark - 批量模式基准测试
// =============================================================================
// 批量模式：一个 RPC 包含 batch_size 个请求
// 减少网络往返次数，大幅提升吞吐量（但增加单次延迟）
// =============================================================================
BenchmarkStats RunBatchBenchmark(EchoService::Stub* stub,
                                  int total_requests,
                                  int inflight_limit,
                                  int batch_size) {
    CompletionQueue cq;
    std::atomic<int> completed{0};
    std::atomic<int> errors{0};
    std::atomic<int> sent_batches{0};

    int total_batches = (total_requests + batch_size - 1) / batch_size;
    std::vector<double> latencies;
    latencies.reserve(total_batches);
    std::mutex lat_mutex;

    std::vector<std::unique_ptr<BatchRpcState>> states;
    states.reserve(inflight_limit);
    for (int i = 0; i < inflight_limit; ++i) {
        states.push_back(std::make_unique<BatchRpcState>());
    }

    auto send_one = [&](BatchRpcState* state) {
        int batch_idx = sent_batches.fetch_add(1);
        state->request.clear_items();
        for (int j = 0; j < batch_size; ++j) {
            auto* item = state->request.add_items();
            item->set_message("batch-" + std::to_string(batch_idx) + "-" + std::to_string(j));
            item->set_timestamp(batch_idx * 1000 + j);
        }
        state->send_time = Clock::now();

        // CompletionQueue 异步 API: AsyncBatchEcho + Finish
        auto reader = stub->AsyncBatchEcho(state->context.get(), state->request, &cq);
        reader->Finish(&state->response, &state->status, state);
    };

    auto on_complete = [&](BatchRpcState* state, bool ok) {
        double latency_ms = std::chrono::duration<double, std::milli>(
            Clock::now() - state->send_time).count();

        if (ok && state->status.ok()) {
            {
                std::lock_guard<std::mutex> lk(lat_mutex);
                latencies.push_back(latency_ms);
            }
        } else {
            errors.fetch_add(1);
        }

        int done = completed.fetch_add(1) + 1;
        if (done < total_batches && sent_batches.load() < total_batches) {
            state->reset();
            send_one(state);
        }
    };

    auto start = Clock::now();

    int initial = std::min(inflight_limit, total_batches);
    for (int i = 0; i < initial; ++i) {
        send_one(states[i].get());
    }

    std::thread poller([&]() {
        void* tag;
        bool ok;
        while (completed.load() < total_batches) {
            if (cq.Next(&tag, &ok)) {
                on_complete(static_cast<BatchRpcState*>(tag), ok);
            }
        }
    });

    poller.join();
    auto end = Clock::now();

    cq.Shutdown();
    void* tag; bool ok;
    while (cq.Next(&tag, &ok)) {}

    double total_seconds = std::chrono::duration<double>(end - start).count();
    int success = completed.load() - errors.load();
    int success_requests = success * batch_size;

    std::sort(latencies.begin(), latencies.end());

    BenchmarkStats stats{};
    stats.total_requests = total_requests;
    stats.total_errors = errors.load() * batch_size;
    stats.total_seconds = total_seconds;
    stats.qps = (success > 0) ? success_requests / total_seconds : 0;
    stats.avg_latency_ms = (success > 0)
        ? std::accumulate(latencies.begin(), latencies.end(), 0.0) / success : 0;
    stats.min_latency_ms = latencies.empty() ? 0 : latencies.front();
    stats.max_latency_ms = latencies.empty() ? 0 : latencies.back();
    stats.p50_latency_ms = latencies.empty() ? 0 : latencies[latencies.size() / 2];
    stats.p99_latency_ms = latencies.empty() ? 0
        : latencies[static_cast<size_t>(latencies.size() * 0.99)];
    return stats;
}

// =============================================================================
// 打印统计结果
// =============================================================================
void PrintStats(const std::string& title, const BenchmarkStats& s) {
    std::cout << "\n┌────────────────────────────────────────────┐\n"
              <<   "│ " << title << "\n"
              <<   "├────────────────────────────────────────────┤\n"
              <<   "│ 总请求数:     " << s.total_requests << "\n"
              <<   "│ 错误数:       " << s.total_errors << "\n"
              <<   "│ 总耗时:       " << std::fixed << std::setprecision(3)
                   << s.total_seconds << " s\n"
              <<   "│ QPS:          " << std::setprecision(1) << s.qps << "\n"
              <<   "│ 平均延迟:     " << std::setprecision(3)
                   << s.avg_latency_ms << " ms\n"
              <<   "│ 最小延迟:     " << s.min_latency_ms << " ms\n"
              <<   "│ 最大延迟:     " << s.max_latency_ms << " ms\n"
              <<   "│ P50 延迟:     " << s.p50_latency_ms << " ms\n"
              <<   "│ P99 延迟:     " << s.p99_latency_ms << " ms\n"
              <<   "└────────────────────────────────────────────┘\n";
}

int main(int argc, char* argv[]) {
    SetConsoleUtf8();  // 设置终端为 UTF-8，防止中文乱码

    try {
        std::string target = "127.0.0.1:50051";
        int total_requests = 10000;
        int inflight_limit = 100;
        int batch_size = 0;  // 0 = unary 模式
        std::string mode = "unary";

        if (argc > 1) target = argv[1];
        if (argc > 2) total_requests = std::atoi(argv[2]);
        if (argc > 3) inflight_limit = std::atoi(argv[3]);
        if (argc > 4) { mode = argv[4]; if (mode == "batch") batch_size = 100; }
        if (argc > 5) batch_size = std::atoi(argv[5]);

        std::cout << "==================================================\n"
                  << "  gRPC 异步客户端基准测试\n"
                  << "  目标地址: " << target << "\n"
                  << "  总请求数: " << total_requests << "\n"
                  << "  并发数:   " << inflight_limit << "\n"
                  << "  模式:     " << mode << "\n";
        if (batch_size > 0) {
            std::cout << "  批量大小: " << batch_size << "\n";
        }
        std::cout << "==================================================\n";

        // 创建 Channel 和 Stub
        auto channel = grpc::CreateChannel(target, grpc::InsecureChannelCredentials());
        auto stub = EchoService::NewStub(channel);

        // 等待连接就绪
        std::cout << "等待连接...";
        if (channel->WaitForConnected(
                std::chrono::system_clock::now() + std::chrono::seconds(5))) {
            std::cout << " 已连接\n";
        } else {
            std::cout << " 连接超时\n";
            std::cout << "请确认服务器已启动，且端口正确（默认 50051）\n";
            std::cout << "按回车键退出...";
            std::cin.get();
            return 1;
        }

        // 预热（发送少量请求，让连接和 JIT 就绪）
        std::cout << "预热中...\n";
        if (batch_size == 0) {
            RunUnaryBenchmark(stub.get(), 100, 10);
        } else {
            RunBatchBenchmark(stub.get(), 100, 10, batch_size);
        }

        // 正式测试
        std::cout << "开始测试...\n";
        BenchmarkStats stats;
        if (batch_size == 0) {
            stats = RunUnaryBenchmark(stub.get(), total_requests, inflight_limit);
        } else {
            stats = RunBatchBenchmark(stub.get(), total_requests, inflight_limit, batch_size);
        }

        PrintStats(mode + " 异步基准测试结果", stats);
    } catch (const std::exception& e) {
        std::cerr << "异常: " << e.what() << "\n";
    } catch (...) {
        std::cerr << "未知异常\n";
    }

    std::cout << "按回车键退出...";
    std::cin.get();
    return 0;
}
