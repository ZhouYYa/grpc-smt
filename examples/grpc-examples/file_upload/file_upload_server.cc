// =============================================================================
// file_upload_server.cc - gRPC 客户端流式文件上传服务端
// =============================================================================
// 功能：
//   1. 实现 FileUpload::Service，用 ServerReader 读取客户端流式分块数据
//   2. 将分块数据写入服务端本地 uploads/ 目录
//   3. 使用共享线程池 thread_pool.hpp 处理文件写入（支持并发上传）
//   4. 统计总字节数、校验分块顺序（chunk_index）
//
// 运行：
//   ./file_upload_server        （监听 0.0.0.0:50052）
// =============================================================================

#include <grpcpp/grpcpp.h>
#include "file_upload.pb.h"        // protobuf 生成的消息头
#include "file_upload.grpc.pb.h"   // gRPC 生成的服务头

#include <iostream>
#include <fstream>
#include <sstream>
#include <string>
#include <atomic>
#include <chrono>
#include <mutex>
#include <filesystem>

#include "thread_pool.hpp"   // 共享：C++17 线程池
#include "console_util.hpp"  // 共享：Windows UTF-8 终端

namespace fs = std::filesystem;

// =============================================================================
// 文件上传服务实现
// =============================================================================
class FileUploadServiceImpl final : public file_upload::FileUpload::Service {
public:
    // 构造函数：接收线程池引用与上传目录路径
    FileUploadServiceImpl(ThreadPool& pool, const std::string& upload_dir)
        : pool_(pool), upload_dir_(upload_dir), file_counter_(0) {
        // 启动时确保上传目录存在（递归创建）
        fs::create_directories(upload_dir_);
    }

    // --------------------------------------------------------------------------
    // 客户端流式上传：通过 ServerReader 读取分块流
    // --------------------------------------------------------------------------
    grpc::Status UploadFile(grpc::ServerContext* context,
                            grpc::ServerReader<file_upload::FileChunk>* reader,
                            file_upload::UploadResponse* response) override {
        file_upload::FileChunk chunk;

        // 为本次上传生成唯一文件 ID（时间戳 + 自增序号）
        std::string file_id = generate_file_id();

        std::string filename;        // 净化后的文件名
        std::string filepath;        // 服务端保存的完整路径
        std::ofstream ofs;           // 目标文件输出流

        int64_t total_bytes = 0;     // 累计接收字节数
        int32_t expected_index = 0;  // 期望的下一个分块索引（顺序校验）
        int32_t total_chunks = 0;    // 分块总数
        bool first_chunk = true;     // 是否为第一个分块（用于初始化文件）

        // 循环读取客户端发送的分块流，直到客户端 WritesDone
        while (reader->Read(&chunk)) {
            // ---- 第一个分块：初始化输出文件 ----
            if (first_chunk) {
                filename = sanitize_filename(chunk.filename());
                filepath = upload_dir_ + "/" + file_id + "_" + filename;
                ofs.open(filepath, std::ios::binary | std::ios::trunc);
                if (!ofs.is_open()) {
                    response->set_success(false);
                    response->set_message("无法创建目标文件: " + filepath);
                    response->set_total_bytes(0);
                    response->set_file_id(file_id);
                    return grpc::Status(grpc::StatusCode::INTERNAL, "文件创建失败");
                }
                total_chunks = chunk.total_chunks();
                first_chunk = false;
            }

            // ---- 校验分块顺序：chunk_index 必须与 expected_index 一致 ----
            if (chunk.chunk_index() != expected_index) {
                {
                    std::lock_guard<std::mutex> lk(log_mutex_);
                    std::cerr << "[服务端] [" << file_id << "] 分块顺序错误: 期望 "
                              << expected_index << " 实际 " << chunk.chunk_index()
                              << std::endl;
                }
                ofs.close();
                fs::remove(filepath);  // 删除不完整文件
                response->set_success(false);
                response->set_message("分块顺序错误: 期望 " +
                    std::to_string(expected_index) + " 实际 " +
                    std::to_string(chunk.chunk_index()));
                response->set_total_bytes(total_bytes);
                response->set_file_id(file_id);
                return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "分块顺序错误");
            }

            // ---- 通过线程池写入分块数据 ----
            // 拷贝数据到独立 string，避免 lambda 捕获 protobuf 内部缓冲的悬空引用
            const std::string data(chunk.data().data(), chunk.data().size());
            // 将磁盘写入任务提交到线程池，并立即等待完成以保证分块写入顺序
            auto fut = pool_.submit([&ofs, &data]() {
                ofs.write(data.data(), static_cast<std::streamsize>(data.size()));
            });
            fut.get();  // 阻塞至写入完成，确保顺序正确

            total_bytes += chunk.data().size();
            total_chunks = chunk.total_chunks();
            expected_index++;

            // ---- 打印接收进度 ----
            {
                std::lock_guard<std::mutex> lk(log_mutex_);
                std::cout << "[服务端] [" << file_id << "] 收到分块 "
                          << chunk.chunk_index() + 1 << "/" << total_chunks
                          << " (" << chunk.data().size() << " 字节)" << std::endl;
            }

            // ---- 检查客户端是否中途取消 ----
            if (context->IsCancelled()) {
                ofs.close();
                fs::remove(filepath);
                response->set_success(false);
                response->set_message("客户端取消上传");
                response->set_total_bytes(total_bytes);
                response->set_file_id(file_id);
                return grpc::Status(grpc::StatusCode::CANCELLED, "客户端取消");
            }
        }

        // ---- 未收到任何数据：空流 ----
        if (first_chunk) {
            response->set_success(false);
            response->set_message("未收到任何数据");
            response->set_total_bytes(0);
            response->set_file_id(file_id);
            return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "空流");
        }

        ofs.close();

        // ---- 构造成功响应 ----
        response->set_success(true);
        response->set_message("文件上传成功，共 " + std::to_string(expected_index) +
                              " 个分块");
        response->set_total_bytes(total_bytes);
        response->set_file_id(file_id);

        {
            std::lock_guard<std::mutex> lk(log_mutex_);
            std::cout << "[服务端] [" << file_id << "] 上传完成: " << filename
                      << " | 总字节: " << total_bytes
                      << " | 分块: " << expected_index << "/" << total_chunks
                      << std::endl;
        }

        return grpc::Status::OK;
    }

private:
    ThreadPool&            pool_;         // 共享线程池（处理文件写入）
    std::string            upload_dir_;   // 上传文件保存目录
    std::atomic<uint64_t>  file_counter_; // 文件 ID 自增序号
    std::mutex             log_mutex_;    // 控制台输出互斥锁（多线程并发上传时）

    // 生成唯一文件 ID：file_<毫秒时间戳>_<自增序号>
    std::string generate_file_id() {
        auto now = std::chrono::system_clock::now();
        auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            now.time_since_epoch()).count();
        uint64_t seq = file_counter_.fetch_add(1);
        std::ostringstream oss;
        oss << "file_" << ms << "_" << seq;
        return oss.str();
    }

    // 文件名净化：仅保留文件名部分，防止目录穿越攻击（如 ../../etc/passwd）
    std::string sanitize_filename(const std::string& name) {
        std::string safe = name;
        // 截取最后一个路径分隔符之后的内容
        size_t pos = safe.find_last_of("/\\");
        if (pos != std::string::npos) {
            safe = safe.substr(pos + 1);
        }
        if (safe.empty()) safe = "unnamed";
        return safe;
    }
};

// =============================================================================
// 主函数
// =============================================================================
int main(int argc, char* argv[]) {
    // 设置终端为 UTF-8，确保中文输出正常
    SetConsoleUtf8();

    try {
        const std::string server_address = "0.0.0.0:50052";
        const std::string upload_dir = "uploads";

        // 创建线程池：工作线程负责并发执行各上传会话的文件写入任务
        ThreadPool pool(4);
        std::cout << "[服务端] 线程池已启动，工作线程数: " << pool.worker_count()
                  << std::endl;

        // 实例化服务实现
        FileUploadServiceImpl service(pool, upload_dir);

        // 构建 gRPC 服务器
        grpc::ServerBuilder builder;
        builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
        builder.RegisterService(&service);
        // 设置 gRPC 同步服务器使用的完成队列数量（影响并发 RPC 处理能力）
        builder.SetSyncServerOption(grpc::ServerBuilder::NUM_CQS, 4);

        // 启动服务器
        std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
        std::cout << "[服务端] 文件上传服务已启动，监听: " << server_address << std::endl;
        std::cout << "[服务端] 上传保存目录: " << fs::absolute(upload_dir).string()
                  << std::endl;
        std::cout << "[服务端] 等待客户端上传... (Ctrl+C 停止服务)" << std::endl;

        // 阻塞等待，直到服务器关闭
        server->Wait();
    } catch (const std::exception& e) {
        std::cerr << "[服务端] 发生异常: " << e.what() << std::endl;
    } catch (...) {
        std::cerr << "[服务端] 发生未知异常" << std::endl;
    }

    std::cout << "按回车键退出..." << std::endl;
    std::cin.get();
    return 0;
}
