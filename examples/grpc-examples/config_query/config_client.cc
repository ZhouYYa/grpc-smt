// =============================================================================
// config_client.cc - 配置查询客户端 (交互式菜单)
// =============================================================================
// 本文件通过交互式菜单调用 ConfigService 的四个 RPC：
//   1. GetConfig   —— Unary：输入 key 查询单个配置
//   2. SetConfig   —— Unary：输入 key-value 更新/新增配置
//   3. ListConfigs —— Unary：输入前缀列出配置
//   4. WatchConfig —— Server Streaming：持续接收配置变更通知
//   0. 退出
//
// 关键知识点：
//   - Unary RPC：stub->GetConfig / SetConfig / ListConfigs 同步调用
//   - Server Streaming：stub->WatchConfig 返回 ClientReader，循环 Read()
//   - Channel：通过 grpc::CreateChannel 建立与服务端的连接
// =============================================================================

#include <chrono>
#include <ctime>
#include <iostream>
#include <memory>
#include <string>

// gRPC 与 protobuf 头文件
#include <grpcpp/grpcpp.h>
#include "config_query.pb.h"
#include "config_query.grpc.pb.h"

// 共享头文件（上级目录，已通过顶层 CMake 的 include_directories 包含）
#include "console_util.hpp"

// 服务端地址（与服务端监听端口一致）
static const std::string SERVER_ADDRESS = "localhost:50054";

// =========================================================================
// 辅助函数：将 Unix 时间戳格式化为可读时间字符串
// =========================================================================
static std::string FormatTime(int64_t timestamp) {
    std::time_t t = static_cast<std::time_t>(timestamp);
    std::tm tm_buf;
#ifdef _WIN32
    localtime_s(&tm_buf, &t);
#else
    localtime_r(&t, &tm_buf);
#endif
    char buf[64];
    std::strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", &tm_buf);
    return std::string(buf);
}

// =========================================================================
// 辅助函数：打印分隔线
// =========================================================================
static void PrintSeparator() {
    std::cout << "----------------------------------------" << std::endl;
}

// =========================================================================
// 辅助函数：打印单个配置项
// =========================================================================
static void PrintConfigItem(const configquery::ConfigItem& item) {
    std::cout << "  键名:  " << item.key() << std::endl;
    std::cout << "  值:    " << item.value() << std::endl;
    std::cout << "  说明:  " << item.description() << std::endl;
    std::cout << "  更新:  " << FormatTime(item.updated_at()) << std::endl;
}

// =========================================================================
// ConfigClient - 配置客户端封装
// =========================================================================
class ConfigClient {
public:
    // 构造函数：创建 gRPC Channel 和 Stub
    explicit ConfigClient(std::shared_ptr<grpc::Channel> channel)
        : stub_(configquery::ConfigService::NewStub(channel)) {}

    // ----------------------------------------------------------------------
    // 查询配置（Unary RPC）
    // ----------------------------------------------------------------------
    void GetConfig(const std::string& key) {
        // 构造请求
        configquery::GetConfigRequest request;
        request.set_key(key);

        // 响应对象和上下文
        configquery::ConfigResponse response;
        grpc::ClientContext context;

        // 同步调用 Unary RPC（阻塞直到收到响应）
        grpc::Status status = stub_->GetConfig(&context, request, &response);

        if (status.ok()) {
            // RPC 调用成功（检查业务层面的 success 字段）
            std::cout << "查询结果:" << std::endl;
            PrintSeparator();
            if (response.success()) {
                PrintConfigItem(response.item());
            } else {
                std::cout << "  失败: " << response.message() << std::endl;
            }
        } else {
            // RPC 调用本身失败（网络错误、服务端未启动等）
            std::cout << "RPC 调用失败: " << status.error_message() << std::endl;
        }
    }

    // ----------------------------------------------------------------------
    // 设置配置（Unary RPC）
    // ----------------------------------------------------------------------
    void SetConfig(const std::string& key, const std::string& value) {
        configquery::SetConfigRequest request;
        request.set_key(key);
        request.set_value(value);

        configquery::ConfigResponse response;
        grpc::ClientContext context;

        grpc::Status status = stub_->SetConfig(&context, request, &response);

        if (status.ok()) {
            std::cout << "设置结果:" << std::endl;
            PrintSeparator();
            if (response.success()) {
                std::cout << "  " << response.message() << std::endl;
                PrintConfigItem(response.item());
            } else {
                std::cout << "  失败: " << response.message() << std::endl;
            }
        } else {
            std::cout << "RPC 调用失败: " << status.error_message() << std::endl;
        }
    }

    // ----------------------------------------------------------------------
    // 列出所有配置（Unary RPC，支持前缀过滤）
    // ----------------------------------------------------------------------
    void ListConfigs(const std::string& prefix) {
        configquery::ListConfigsRequest request;
        request.set_prefix(prefix);

        configquery::ConfigListResponse response;
        grpc::ClientContext context;

        grpc::Status status = stub_->ListConfigs(&context, request, &response);

        if (status.ok()) {
            std::cout << "配置列表（共 " << response.total() << " 条）:" << std::endl;
            PrintSeparator();
            // 遍历 repeated 字段 items
            for (int i = 0; i < response.items_size(); ++i) {
                const configquery::ConfigItem& item = response.items(i);
                std::cout << "  [" << (i + 1) << "] "
                          << item.key() << " = " << item.value()
                          << "  (" << item.description() << ")" << std::endl;
            }
            if (response.items_size() == 0) {
                std::cout << "  （无匹配配置）" << std::endl;
            }
        } else {
            std::cout << "RPC 调用失败: " << status.error_message() << std::endl;
        }
    }

    // ----------------------------------------------------------------------
    // 监听配置变更（Server Streaming RPC）
    // ----------------------------------------------------------------------
    // 客户端发送一次 WatchRequest，然后持续读取服务端推送的 ConfigChange。
    // 使用 ClientReader::Read() 循环读取，返回 false 表示流结束。
    // ----------------------------------------------------------------------
    void WatchConfig(const std::string& prefix) {
        configquery::WatchRequest request;
        request.set_prefix(prefix);

        grpc::ClientContext context;
        // 设置一个较长的超时，避免过早断开（这里不设 deadline，持续监听）

        // 创建流式读取器（此时请求已发送给服务端）
        std::unique_ptr<grpc::ClientReader<configquery::ConfigChange>> reader(
            stub_->WatchConfig(&context, request));

        std::cout << "开始监听配置变更（前缀='" << prefix << "'）..." << std::endl;
        std::cout << "（每 2~3 秒会收到一条变更通知，按 Ctrl+C 可停止）" << std::endl;
        PrintSeparator();

        configquery::ConfigChange change;
        int recv_count = 0;

        // 循环读取服务端推送的消息，直到流结束
        while (reader->Read(&change)) {
            ++recv_count;
            std::cout << "  [变更 #" << recv_count << "] "
                      << change.key()
                      << ": \"" << change.old_value()
                      << "\" -> \"" << change.new_value() << "\""
                      << "  (时间: " << FormatTime(change.timestamp()) << ")"
                      << std::endl;
        }

        // 检查流结束后的最终状态
        grpc::Status status = reader->Finish();
        if (status.ok()) {
            std::cout << "\n监听结束，共收到 " << recv_count << " 条变更通知。" << std::endl;
        } else {
            std::cout << "\n监听异常结束: " << status.error_message() << std::endl;
            std::cout << "（已收到 " << recv_count << " 条变更通知）" << std::endl;
        }
    }

private:
    // gRPC Stub：由 proto 生成的客户端桩，封装了所有 RPC 调用
    std::unique_ptr<configquery::ConfigService::Stub> stub_;
};

// =========================================================================
// main - 客户端入口（交互式菜单）
// =========================================================================
int main() {
    // 设置 Windows 终端为 UTF-8
    SetConsoleUtf8();

    try {
        std::cout << "========================================" << std::endl;
        std::cout << "   配置查询客户端 (gRPC Unary 示例)" << std::endl;
        std::cout << "   服务端: " << SERVER_ADDRESS << std::endl;
        std::cout << "========================================" << std::endl;

        // 创建 Channel 连接到服务端
        auto channel = grpc::CreateChannel(
            SERVER_ADDRESS, grpc::InsecureChannelCredentials());

        // 尝试连接（非阻塞，等待实际 RPC 调用时才真正建立连接）
        std::cout << "正在连接服务端..." << std::endl;
        if (!channel->WaitForConnected(
                std::chrono::system_clock::now() + std::chrono::seconds(5))) {
            std::cout << "警告：未能连接到服务端（将在调用时重试）。" << std::endl;
        } else {
            std::cout << "已连接到服务端。" << std::endl;
        }

        // 创建客户端实例
        ConfigClient client(channel);

        // 交互式菜单循环
        while (true) {
            std::cout << std::endl;
            PrintSeparator();
            std::cout << "  1. 查询配置（GetConfig）" << std::endl;
            std::cout << "  2. 设置配置（SetConfig）" << std::endl;
            std::cout << "  3. 列出所有配置（ListConfigs）" << std::endl;
            std::cout << "  4. 监听配置变更（WatchConfig）" << std::endl;
            std::cout << "  0. 退出" << std::endl;
            PrintSeparator();
            std::cout << "请选择操作: ";

            std::string choice;
            std::getline(std::cin, choice);

            if (choice == "1") {
                // ---- 查询配置 ----
                std::cout << "请输入配置键名（如 server.port）: ";
                std::string key;
                std::getline(std::cin, key);
                if (key.empty()) {
                    std::cout << "键名不能为空。" << std::endl;
                } else {
                    client.GetConfig(key);
                }
            } else if (choice == "2") {
                // ---- 设置配置 ----
                std::cout << "请输入配置键名: ";
                std::string key;
                std::getline(std::cin, key);
                std::cout << "请输入配置值: ";
                std::string value;
                std::getline(std::cin, value);
                if (key.empty()) {
                    std::cout << "键名不能为空。" << std::endl;
                } else {
                    client.SetConfig(key, value);
                }
            } else if (choice == "3") {
                // ---- 列出配置 ----
                std::cout << "请输入前缀（直接回车列出全部）: ";
                std::string prefix;
                std::getline(std::cin, prefix);
                client.ListConfigs(prefix);
            } else if (choice == "4") {
                // ---- 监听变更 ----
                std::cout << "请输入监听前缀（直接回车监听全部）: ";
                std::string prefix;
                std::getline(std::cin, prefix);
                std::cout << std::endl;
                client.WatchConfig(prefix);
            } else if (choice == "0") {
                // ---- 退出 ----
                std::cout << "再见！" << std::endl;
                break;
            } else {
                std::cout << "无效选择，请重新输入。" << std::endl;
            }
        }

    } catch (const std::exception& e) {
        // 捕获并报告异常
        std::cerr << "客户端异常: " << e.what() << std::endl;
        std::cerr << "按回车键退出...";
        std::cin.get();
        return 1;
    }

    return 0;
}
