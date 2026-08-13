# =============================================================================
# CMakeLists.txt - bidi_chat 子项目构建脚本
# =============================================================================
# 项目: gRPC 双向流式 RPC (Bidirectional Streaming) - 实时聊天
#
# 生成目标:
#   bidi_chat_proto   - 静态库（由 proto 生成的 C++ 代码）
#   bidi_chat_server  - 聊天服务器可执行文件
#   bidi_chat_client  - 聊天客户端可执行文件
#
# 依赖关系:
#   bidi_chat_server → bidi_chat_proto → gRPC::grpc++ + protobuf::libprotobuf
#   bidi_chat_client → bidi_chat_proto → gRPC::grpc++ + protobuf::libprotobuf
#
# 共享头文件 (thread_pool.hpp, console_util.hpp) 在上级目录，
# 已通过顶层 CMakeLists.txt 的 include_directories(${CMAKE_CURRENT_SOURCE_DIR}) 包含。
# =============================================================================

# -----------------------------------------------------------------------------
# 1. 定义 Proto 文件和生成路径
# -----------------------------------------------------------------------------
set(PROTO_FILE "${CMAKE_CURRENT_SOURCE_DIR}/bidi_chat.proto")
set(GENERATED_DIR "${CMAKE_CURRENT_BINARY_DIR}")

# protoc 生成的 4 个文件:
#   bidi_chat.pb.cc       - protobuf 消息序列化/反序列化代码
#   bidi_chat.pb.h        - protobuf 消息类声明
#   bidi_chat.grpc.pb.cc  - gRPC 服务/客户端桩代码
#   bidi_chat.grpc.pb.h   - gRPC 服务基类和 Stub 类声明
set(PROTO_GEN_FILES
    "${GENERATED_DIR}/bidi_chat.pb.cc"
    "${GENERATED_DIR}/bidi_chat.pb.h"
    "${GENERATED_DIR}/bidi_chat.grpc.pb.cc"
    "${GENERATED_DIR}/bidi_chat.grpc.pb.h"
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
    COMMENT "Generating protobuf + gRPC C++ code for bidi_chat"
    VERBATIM
)

# -----------------------------------------------------------------------------
# 3. 将生成的 Proto 代码编译为静态库
# -----------------------------------------------------------------------------
# 作为静态库方便 server 和 client 共享，避免重复编译
# PUBLIC 链接 gRPC 和 protobuf，使得依赖此库的目标自动获得这些依赖
# -----------------------------------------------------------------------------
add_library(bidi_chat_proto STATIC ${PROTO_GEN_FILES})

# 将生成目录添加为 PUBLIC include 路径
# 这样 server 和 client 可以直接 #include "bidi_chat.grpc.pb.h"
target_include_directories(bidi_chat_proto PUBLIC ${GENERATED_DIR})

# 链接 gRPC C++ 运行库和 protobuf 运行库
target_link_libraries(bidi_chat_proto
    PUBLIC
        gRPC::grpc++           # gRPC C++ 同步 API 运行库
        protobuf::libprotobuf   # protobuf 运行库
)

# -----------------------------------------------------------------------------
# 4. 构建聊天服务器
# -----------------------------------------------------------------------------
add_executable(bidi_chat_server bidi_chat_server.cc)
target_link_libraries(bidi_chat_server PRIVATE bidi_chat_proto)

# -----------------------------------------------------------------------------
# 5. 构建聊天客户端
# -----------------------------------------------------------------------------
add_executable(bidi_chat_client bidi_chat_client.cc)
target_link_libraries(bidi_chat_client PRIVATE bidi_chat_proto)
