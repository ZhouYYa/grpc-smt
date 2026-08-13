// =============================================================================
// sync_client.cc - gRPC 同步客户端基准测试（用于性能对比）
// =============================================================================
// 同步客户端：用线程池并发发送同步 RPC
// 每个线程阻塞等待响应，并发数 = 线程数
//
// 对比异步客户端：异步客户端用 CompletionQueue 事件驱动，
// 单个线程可管理数百个在途 RPC，线程数远少于并发数
// =============================================================================

#include <grpcpp/grpcpp.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <iostream>
#include <memory>
#include <string>
#include <vector>
#include <numeric>
#include <iomanip>

#include "thread_pool.hpp"
#include "console_util.hpp"
#include "echo.grpc.pb.h"

using grpc::Channel;
using grpc::ClientContext;
using grpc::Status;
using echo::EchoService;
using echo::EchoRequest;
using echo::EchoResponse;
using echo::BatchRequest;
using echo::BatchResponse;

using Clock = std::chrono::steady_clock;

struct BenchmarkStats {
    long long total_requests;
    long long total_errors;
    double    total_seconds;
    double    qps;
    double    avg_latency_ms;
    double    p50_latency_ms;
    double    p99_latency_ms;
};

BenchmarkStats RunSyncBenchmark(EchoService::Stub* stub,
                                 int total_requests,
                                 int concurrency) {
    ThreadPool pool(concurrency);
    std::atomic<int> completed{0};
    std::atomic<int> errors{0};
    std::atomic<int> next_id{0};

    std::vector<double> latencies(total_requests, 0);
    std::atomic<int> lat_idx{0};

    auto start = Clock::now();

    std::vector<std::future<void>> futures;
    futures.reserve(total_requests);

    for (int i = 0; i < total_requests; ++i) {
        futures.push_back(pool.submit([&, i]() {
            EchoRequest req;
            req.set_message("sync-" + std::to_string(i));
            req.set_timestamp(i);
            EchoResponse resp;
            ClientContext ctx;

            auto t0 = Clock::now();
            Status status = stub->Echo(&ctx, req, &resp);
            auto t1 = Clock::now();

            double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
            int idx = lat_idx.fetch_add(1);
            latencies[idx] = ms;

            if (!status.ok()) {
                errors.fetch_add(1);
            }
            completed.fetch_add(1);
        }));
    }

    for (auto& f : futures) f.get();

    auto end = Clock::now();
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
    stats.p50_latency_ms = latencies[latencies.size() / 2];
    stats.p99_latency_ms = latencies[static_cast<size_t>(latencies.size() * 0.99)];
    return stats;
}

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
              <<   "│ P50 延迟:     " << s.p50_latency_ms << " ms\n"
              <<   "│ P99 延迟:     " << s.p99_latency_ms << " ms\n"
              <<   "└────────────────────────────────────────────┘\n";
}

int main(int argc, char* argv[]) {
    SetConsoleUtf8();  // 设置终端为 UTF-8，防止中文乱码

    try {
        std::string target = "127.0.0.1:50051";  // 与 sync_server 统一端口
        int total_requests = 10000;
        int concurrency = 100;

        if (argc > 1) target = argv[1];
        if (argc > 2) total_requests = std::atoi(argv[2]);
        if (argc > 3) concurrency = std::atoi(argv[3]);

        std::cout << "==================================================\n"
                  << "  gRPC 同步客户端基准测试\n"
                  << "  目标: " << target << "  请求数: " << total_requests
                  << "  并发: " << concurrency << "\n"
                  << "==================================================\n";

        auto channel = grpc::CreateChannel(target, grpc::InsecureChannelCredentials());
        auto stub = EchoService::NewStub(channel);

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

        std::cout << "预热...\n";
        RunSyncBenchmark(stub.get(), 100, 10);

        std::cout << "开始测试...\n";
        auto stats = RunSyncBenchmark(stub.get(), total_requests, concurrency);
        PrintStats("同步基准测试结果", stats);
    } catch (const std::exception& e) {
        std::cerr << "异常: " << e.what() << "\n";
    } catch (...) {
        std::cerr << "未知异常\n";
    }

    std::cout << "按回车键退出...";
    std::cin.get();
    return 0;
}
