# =============================================================================
# CMakeLists.txt - log_stream 子项目构建脚本
# =============================================================================
# 项目: gRPC 服务端流式 RPC (Server Streaming) - 实时日志推送
#
# 生成目标:
#   log_stream_proto   - 静态库（由 proto 生成的 C++ 代码）
#   log_stream_server  - 日志流服务器可执行文件
#   log_stream_client  - 日志流客户端可执行文件
#
# 依赖关系:
#   log_stream_server → log_stream_proto → gRPC::grpc++ + protobuf::libprotobuf
#   log_stream_client → log_stream_proto → gRPC::grpc++ + protobuf::libprotobuf
#
# 共享头文件 (thread_pool.hpp, console_util.hpp) 在上级目录，
# 已通过顶层 CMakeLists.txt 的 include_directories(${CMAKE_CURRENT_SOURCE_DIR}) 包含。
# =============================================================================

# -----------------------------------------------------------------------------
# 1. 定义 Proto 文件和生成路径
# -----------------------------------------------------------------------------
set(PROTO_FILE "${CMAKE_CURRENT_SOURCE_DIR}/log_stream.proto")
set(GENERATED_DIR "${CMAKE_CURRENT_BINARY_DIR}")

# protoc 生成的 4 个文件:
#   log_stream.pb.cc       - protobuf 消息序列化/反序列化代码
#   log_stream.pb.h        - protobuf 消息类声明
#   log_stream.grpc.pb.cc  - gRPC 服务/客户端桩代码
#   log_stream.grpc.pb.h   - gRPC 服务基类和 Stub 类声明
set(PROTO_GEN_FILES
    "${GENERATED_DIR}/log_stream.pb.cc"
    "${GENERATED_DIR}/log_stream.pb.h"
    "${GENERATED_DIR}/log_stream.grpc.pb.cc"
    "${GENERATED_DIR}/log_stream.grpc.pb.h"
)

# -----------------------------------------------------------------------------
# 2. 生成 Proto 代码的自定义命令
# -----------------------------------------------------------------------------
# 调用 protoc 两次：
#   第一次: --cpp_out  生成 protobuf 消息代码 (.pb.cc / .pb.h)
#   第二次: --grpc_out 生成 gRPC 服务代码  (.grpc.pb.cc / .grpc.pb.h)
#
# 关键: 使用 generator expression $<TARGET_FILE:gRPC::grpc_cpp_plugin>
#       获取 gRPC C++ 插件的可执行文件路径，确保跨配置（Debug/Release）正确
# -----------------------------------------------------------------------------
add_custom_command(
    OUTPUT ${PROTO_GEN_FILES}

    # 第一步：生成 protobuf 消息代码
    COMMAND $<TARGET_FILE:protobuf::protoc>
        "--proto_path=${CMAKE_CURRENT_SOURCE_DIR}"
        "--cpp_out=${GENERATED_DIR}"
        "${PROTO_FILE}"

    # 第二步：生成 gRPC 服务代码（需要指定 grpc 插件）
    COMMAND $<TARGET_FILE:protobuf::protoc>
        "--proto_path=${CMAKE_CURRENT_SOURCE_DIR}"
        "--grpc_out=${GENERATED_DIR}"
        "--plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>"
        "${PROTO_FILE}"

    DEPENDS ${PROTO_FILE}
    COMMENT "Generating protobuf + gRPC C++ code for log_stream"
    VERBATIM
)

# -----------------------------------------------------------------------------
# 3. 将生成的 Proto 代码编译为静态库
# -----------------------------------------------------------------------------
# 作为静态库方便 server 和 client 共享，避免重复编译
# PUBLIC 链接 gRPC 和 protobuf，使得依赖此库的目标自动获得这些依赖
# -----------------------------------------------------------------------------
add_library(log_stream_proto STATIC ${PROTO_GEN_FILES})

# 将生成目录添加为 PUBLIC include 路径
# 这样 server 和 client 可以直接 #include "log_stream.grpc.pb.h"
target_include_directories(log_stream_proto PUBLIC ${GENERATED_DIR})

# 链接 gRPC C++ 运行库和 protobuf 运行库
target_link_libraries(log_stream_proto
    PUBLIC
        gRPC::grpc++           # gRPC C++ 同步 API 运行库
        protobuf::libprotobuf   # protobuf 运行库
)

# -----------------------------------------------------------------------------
# 4. 构建日志流服务器
# -----------------------------------------------------------------------------
add_executable(log_stream_server log_stream_server.cc)
target_link_libraries(log_stream_server PRIVATE log_stream_proto)

# -----------------------------------------------------------------------------
# 5. 构建日志流客户端
# -----------------------------------------------------------------------------
add_executable(log_stream_client log_stream_client.cc)
target_link_libraries(log_stream_client PRIVATE log_stream_proto)
