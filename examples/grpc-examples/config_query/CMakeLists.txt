# =============================================================================
# CMakeLists.txt - config_query 子项目构建脚本
# =============================================================================
# 功能：
#   1. 通过 protoc + grpc_cpp_plugin 生成 config_query.pb.cc / .grpc.pb.cc
#   2. 构建 config_server（服务端）和 config_client（客户端）两个可执行文件
#
# 依赖（由顶层 CMakeLists.txt 已配置）：
#   - Protobuf CONFIG（提供 protobuf::libprotobuf）
#   - gRPC CONFIG（提供 gRPC::grpc++ 和 gRPC::grpc_cpp_plugin 目标）
#   - include_directories 已包含上级目录（thread_pool.hpp / console_util.hpp）
#
# 生成器表达式 $<TARGET_FILE:gRPC::grpc_cpp_plugin>：
#   在构建时展开为 grpc_cpp_plugin.exe 的完整路径，
#   相比硬编码路径，它能在不同平台/安装方式下自动适配。
# =============================================================================

# ---- 1. 定义 proto 文件路径 ----
set(PROTO_FILE "${CMAKE_CURRENT_SOURCE_DIR}/config_query.proto")

# 生成文件的输出目录（.pb.h / .pb.cc / .grpc.pb.h / .grpc.pb.cc 都放这里）
set(PROTO_GEN_DIR "${CMAKE_CURRENT_BINARY_DIR}/generated")

# ---- 2. 调用 protoc 生成消息代码 (.pb.cc / .pb.h) ----
set(PROTO_SRCS "${PROTO_GEN_DIR}/config_query.pb.cc")
set(PROTO_HDRS "${PROTO_GEN_DIR}/config_query.pb.h")

# ---- 3. 调用 grpc_cpp_plugin 生成服务桩代码 (.grpc.pb.cc / .grpc.pb.h) ----
set(GRPC_SRCS "${PROTO_GEN_DIR}/config_query.grpc.pb.cc")
set(GRPC_HDRS "${PROTO_GEN_DIR}/config_query.grpc.pb.h")

# ---- 4. 自定义命令：一次性生成全部 4 个文件 ----
#   protoc 参数说明：
#     --proto_path=<dir>   指定 proto 搜索根目录
#     --cpp_out=<dir>      生成 C++ 消息代码到指定目录
#     --grpc_out=<dir>     生成 gRPC 服务桩代码到指定目录
#     --plugin=protoc-gen-grpc=<path>  指定 gRPC 插件路径
add_custom_command(
    OUTPUT "${PROTO_SRCS}" "${PROTO_HDRS}" "${GRPC_SRCS}" "${GRPC_HDRS}"
    COMMAND ${CMAKE_COMMAND} -E make_directory "${PROTO_GEN_DIR}"
    COMMAND ${Protobuf_PROTOC_EXECUTABLE}
            "--proto_path=${CMAKE_CURRENT_SOURCE_DIR}"
            "--cpp_out=${PROTO_GEN_DIR}"
            "--grpc_out=${PROTO_GEN_DIR}"
            "--plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>"
            "${PROTO_FILE}"
    DEPENDS "${PROTO_FILE}"
    COMMENT "生成 config_query 的 protobuf + gRPC 代码"
    VERBATIM
)

# ---- 5. 生成代码的 include 路径，供 server/client 源文件找到 .pb.h ----
include_directories(${PROTO_GEN_DIR})

# ---- 6. 公共源文件集合（生成的代码） ----
set(GENERATED_SRCS "${PROTO_SRCS}" "${GRPC_SRCS}")

# ---- 7. 构建 config_server（服务端） ----
add_executable(config_server
    config_server.cc
    ${GENERATED_SRCS}
)
target_link_libraries(config_server PRIVATE
    gRPC::grpc++
    protobuf::libprotobuf
)

# ---- 8. 构建 config_client（客户端） ----
add_executable(config_client
    config_client.cc
    ${GENERATED_SRCS}
)
target_link_libraries(config_client PRIVATE
    gRPC::grpc++
    protobuf::libprotobuf
)
