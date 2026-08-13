// =============================================================================
// file_upload_client.cc - gRPC 客户端流式文件上传客户端
// =============================================================================
// 功能：
//   1. 读取本地文件，按 64KB 分块通过 ClientWriter 流式发送
//   2. 支持命令行参数：file_upload_client <文件路径> [服务器地址]
//   3. 实时显示上传进度
//
// 用法：
//   file_upload_client D:\test\bigfile.zip
//   file_upload_client D:\test\bigfile.zip localhost:50052
// =============================================================================

#include <grpcpp/grpcpp.h>
#include "file_upload.pb.h"        // protobuf 生成的消息头
#include "file_upload.grpc.pb.h"   // gRPC 生成的服务头

#include <iostream>
#include <fstream>
#include <string>
#include <vector>
#include <chrono>
#include <filesystem>
#include <iomanip>

#include "console_util.hpp"  // 共享：Windows UTF-8 终端

namespace fs = std::filesystem;

// 每个分块的大小：64 KB
constexpr size_t CHUNK_SIZE = 64 * 1024;

// =============================================================================
// 主函数
// =============================================================================
int main(int argc, char* argv[]) {
    // 设置终端为 UTF-8，确保中文输出正常
    SetConsoleUtf8();

    try {
        // ---- 解析命令行参数 ----
        if (argc < 2) {
            std::cout << "用法: " << argv[0] << " <文件路径> [服务器地址]" << std::endl;
            std::cout << "示例: " << argv[0] << " D:\\test\\bigfile.zip" << std::endl;
            std::cout << "      " << argv[0] << " D:\\test\\bigfile.zip localhost:50052"
                      << std::endl;
            throw std::runtime_error("参数不足");
        }

        std::string filepath = argv[1];
        // 服务器地址默认为 localhost:50052
        std::string server_address = (argc >= 3) ? argv[2] : "localhost:50052";

        // ---- 检查文件是否存在 ----
        if (!fs::exists(filepath)) {
            throw std::runtime_error("文件不存在: " + filepath);
        }

        // 获取文件大小与文件名
        uintmax_t file_size = fs::file_size(filepath);
        std::string filename = fs::path(filepath).filename().string();

        // 计算分块总数（向上取整；空文件至少 1 块）
        int32_t total_chunks =
            static_cast<int32_t>((file_size + CHUNK_SIZE - 1) / CHUNK_SIZE);
        if (total_chunks == 0) total_chunks = 1;

        std::cout << "[客户端] === 文件上传客户端 ===" << std::endl;
        std::cout << "[客户端] 文件名: " << filename << std::endl;
        std::cout << "[客户端] 文件大小: " << file_size << " 字节" << std::endl;
        std::cout << "[客户端] 分块数: " << total_chunks
                  << " (每块 " << CHUNK_SIZE << " 字节)" << std::endl;
        std::cout << "[客户端] 目标服务器: " << server_address << std::endl;
        std::cout << std::string(50, '-') << std::endl;

        // ---- 创建 gRPC 通道与 stub ----
        auto channel = grpc::CreateChannel(server_address, grpc::InsecureChannelCredentials());
        auto stub = file_upload::FileUpload::NewStub(channel);

        // ---- 打开本地文件 ----
        std::ifstream ifs(filepath, std::ios::binary);
        if (!ifs.is_open()) {
            throw std::runtime_error("无法打开文件: " + filepath);
        }

        // ---- 开始流式上传 ----
        grpc::ClientContext context;
        file_upload::UploadResponse response;
        // ClientWriter 用于向服务端流式写入 FileChunk 消息
        std::unique_ptr<grpc::ClientWriter<file_upload::FileChunk>> writer(
            stub->UploadFile(&context, &response));

        auto start_time = std::chrono::steady_clock::now();

        // 读取缓冲区
        std::vector<char> buffer(CHUNK_SIZE);
        int32_t chunk_index = 0;
        uintmax_t sent_bytes = 0;

        // ---- 循环读取文件并分块发送 ----
        while (true) {
            ifs.read(buffer.data(), static_cast<std::streamsize>(CHUNK_SIZE));
            std::streamsize bytes_read = ifs.gcount();

            // 已读完且至少发送过一块 -> 结束（空文件情况除外）
            if (bytes_read == 0 && chunk_index > 0) break;

            // 构造分块消息
            file_upload::FileChunk chunk;
            chunk.set_filename(filename);
            chunk.set_chunk_index(chunk_index);
            chunk.set_total_chunks(total_chunks);
            chunk.set_data(buffer.data(), static_cast<size_t>(bytes_read));
            chunk.set_is_last(chunk_index == total_chunks - 1);

            // 写入流（发送给服务端）
            if (!writer->Write(chunk)) {
                throw std::runtime_error("写入流失败，连接可能已断开");
            }

            sent_bytes += static_cast<size_t>(bytes_read);
            chunk_index++;

            // ---- 显示上传进度 ----
            double progress = (file_size > 0)
                ? (static_cast<double>(sent_bytes) / file_size * 100.0)
                : 100.0;
            std::cout << "\r[客户端] 上传进度: " << std::fixed << std::setprecision(1)
                      << progress << "%  (" << sent_bytes << "/" << file_size
                      << " 字节)  分块 " << chunk_index << "/" << total_chunks
                      << std::flush;

            // 本次读取不足一块，说明文件已读完
            if (bytes_read < static_cast<std::streamsize>(CHUNK_SIZE)) break;
        }

        std::cout << std::endl;

        // ---- 通知服务端客户端写入完成 ----
        writer->WritesDone();

        // ---- 获取服务端响应 ----
        grpc::Status status = writer->Finish();

        auto end_time = std::chrono::steady_clock::now();
        auto elapsed_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time);

        std::cout << std::string(50, '-') << std::endl;

        if (status.ok()) {
            double seconds = elapsed_ms.count() / 1000.0;
            double speed_mb = (seconds > 0)
                ? (file_size / 1024.0 / 1024.0 / seconds) : 0.0;
            std::cout << "[客户端] === 上传成功 ===" << std::endl;
            std::cout << "[客户端] 服务端消息: " << response.message() << std::endl;
            std::cout << "[客户端] 接收字节数: " << response.total_bytes() << std::endl;
            std::cout << "[客户端] 文件 ID: " << response.file_id() << std::endl;
            std::cout << "[客户端] 耗时: " << elapsed_ms.count() << " 毫秒" << std::endl;
            std::cout << "[客户端] 平均速度: " << std::fixed << std::setprecision(2)
                      << speed_mb << " MB/s" << std::endl;
        } else {
            std::cerr << "[客户端] === 上传失败 ===" << std::endl;
            std::cerr << "[客户端] 错误码: " << status.error_code() << std::endl;
            std::cerr << "[客户端] 错误信息: " << status.error_message() << std::endl;
        }
    } catch (const std::exception& e) {
        std::cerr << "[客户端] 发生异常: " << e.what() << std::endl;
    } catch (...) {
        std::cerr << "[客户端] 发生未知异常" << std::endl;
    }

    std::cout << "按回车键退出..." << std::endl;
    std::cin.get();
    return 0;
}
