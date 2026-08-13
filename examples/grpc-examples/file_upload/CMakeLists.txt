# =============================================================================
# file_upload/CMakeLists.txt - 客户端流式文件上传子项目构建脚本
# =============================================================================
# 作用:
#   1. 调用 protoc + grpc_cpp_plugin 生成 file_upload 的 C++ 代码
#   2. 构建 file_upload_server 和 file_upload_client 两个可执行文件
#
# 依赖（由顶层 CMakeLists.txt 提供）:
#   - find_package(Protobuf CONFIG REQUIRED) / find_package(gRPC CONFIG REQUIRED)
#   - include_directories(上级目录) -> thread_pool.hpp, console_util.hpp 可直接 include
# =============================================================================

# -----------------------------------------------------------------------------
# 1. 生成 proto 代码
# -----------------------------------------------------------------------------
set(PROTO_FILE ${CMAKE_CURRENT_SOURCE_DIR}/file_upload.proto)

# 生成代码输出目录
set(GENERATED_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
file(MAKE_DIRECTORY ${GENERATED_DIR})

# 生成的源文件与头文件路径
set(PROTO_SRCS ${GENERATED_DIR}/file_upload.pb.cc)
set(PROTO_HDRS ${GENERATED_DIR}/file_upload.pb.h)
set(GRPC_SRCS  ${GENERATED_DIR}/file_upload.grpc.pb.cc)
set(GRPC_HDRS  ${GENERATED_DIR}/file_upload.grpc.pb.h)

# 用 add_custom_command 调用 protoc 生成 cpp 与 grpc 代码
#   --proto_path : 指定 proto 文件搜索路径
#   --cpp_out    : 输出 protobuf 消息代码
#   --grpc_out   : 输出 gRPC 服务代码
#   --plugin     : 指定 grpc 插件，使用 generator expression 定位插件路径
add_custom_command(
    OUTPUT ${PROTO_SRCS} ${PROTO_HDRS} ${GRPC_SRCS} ${GRPC_HDRS}
    COMMAND $<TARGET_FILE:protobuf::protoc>
            --proto_path=${CMAKE_CURRENT_SOURCE_DIR}
            --cpp_out=${GENERATED_DIR}
            --grpc_out=${GENERATED_DIR}
            --plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>
            ${PROTO_FILE}
    DEPENDS ${PROTO_FILE}
    COMMENT "Generating gRPC + protobuf code for file_upload"
    VERBATIM
)

# 让目标能找到生成的头文件
include_directories(${GENERATED_DIR})

# -----------------------------------------------------------------------------
# 2. 构建服务端
# -----------------------------------------------------------------------------
add_executable(file_upload_server
    file_upload_server.cc
    ${PROTO_SRCS}
    ${GRPC_SRCS}
)
target_link_libraries(file_upload_server
    gRPC::grpc++
    protobuf::libprotobuf
)

# -----------------------------------------------------------------------------
# 3. 构建客户端
# -----------------------------------------------------------------------------
add_executable(file_upload_client
    file_upload_client.cc
    ${PROTO_SRCS}
    ${GRPC_SRCS}
)
target_link_libraries(file_upload_client
    gRPC::grpc++
    protobuf::libprotobuf
)
