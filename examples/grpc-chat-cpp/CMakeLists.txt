# =============================================================================
# CMakeLists.txt - gRPC 双向流式聊天应用构建脚本
# =============================================================================
# 构建步骤 (在项目根目录下执行):
#   1. 设置 vcpkg 工具链 (VS 内置):
#        set VCPKG_ROOT=C:\Program Files\Microsoft Visual Studio\18\Community\VC\vcpkg
#   2. 配置 (会自动通过 vcpkg 安装 gRPC/protobuf):
#        cmake -B build -S . -DCMAKE_TOOLCHAIN_FILE="%VCPKG_ROOT%\scripts\buildsystems\vcpkg.cmake"
#   3. 编译:
#        cmake --build build --config Release
#   4. 运行:
#        .\build\Release\chat_server.exe
#        .\build\Release\chat_client.exe
# =============================================================================

cmake_minimum_required(VERSION 3.20)

project(grpc-chat-cpp LANGUAGES CXX)

# ---- C++ 标准 ----
set(CMAKE_CXX_STANDARD 17)          # gRPC C++ 需要 C++14 以上, 这里用 C++17
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# ---- MSVC UTF-8 源码编码 ----
# 源文件含中文注释且以 UTF-8 保存, MSVC 默认按系统代码页(936/GBK)解析会乱码,
# 导致语法错误。/utf-8 同时设置源码编码和执行字符集为 UTF-8。
if(MSVC)
    add_compile_options(/utf-8)
endif()

# ---- 寻找依赖包 (由 vcpkg 工具链提供) ----
# protobuf: 提供 protoc 编译器和运行时库
# gRPC:     提供 gRPC 核心库和 C++ 插件
find_package(Protobuf CONFIG REQUIRED)
find_package(gRPC CONFIG REQUIRED)

# 打印找到的 protoc 和 grpc 插件路径 (便于排错)
# 注意: vcpkg 安装的 gRPC 把插件暴露为 imported target gRPC::grpc_cpp_plugin,
#        而非变量 gRPC_CPP_PLUGIN_EXECUTABLE, 因此用 generator expression 取其路径
message(STATUS " protoc      : ${Protobuf_PROTOC_EXECUTABLE}")
message(STATUS " grpc_cpp_plugin target : gRPC::grpc_cpp_plugin")

# ---- 动态生成 proto 代码 ----
# proto 文件会被编译成两个 C++ 文件:
#   chat.pb.cc / chat.pb.h         - 由 protoc 生成, 包含消息类的序列化/反序列化
#   chat.grpc.pb.cc / chat.grpc.pb.h - 由 grpc_cpp_plugin 生成, 包含 Service 基类和 Stub
set(PROTO_FILE ${CMAKE_CURRENT_SOURCE_DIR}/chat.proto)
set(GENERATED_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
file(MAKE_DIRECTORY ${GENERATED_DIR})

set(GENERATED_FILES
    ${GENERATED_DIR}/chat.pb.cc
    ${GENERATED_DIR}/chat.pb.h
    ${GENERATED_DIR}/chat.grpc.pb.cc
    ${GENERATED_DIR}/chat.grpc.pb.h
)

# 自定义命令: 调用 protoc + grpc_cpp_plugin 生成代码
# $<TARGET_FILE:gRPC::grpc_cpp_plugin> 是 generator expression,
#   在构建时解析为 gRPC::grpc_cpp_plugin 这个 imported target 的 exe 路径
add_custom_command(
    OUTPUT ${GENERATED_FILES}
    COMMAND ${Protobuf_PROTOC_EXECUTABLE}
        --proto_path=${CMAKE_CURRENT_SOURCE_DIR}      # .proto 文件搜索路径
        --cpp_out=${GENERATED_DIR}                     # 生成消息类 (xxx.pb.cc/h)
        --grpc_out=${GENERATED_DIR}                    # 生成 gRPC 服务代码 (xxx.grpc.pb.cc/h)
        --plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>  # 指定 gRPC C++ 插件
        ${PROTO_FILE}
    DEPENDS ${PROTO_FILE}
    COMMENT "Generating gRPC C++ code from ${PROTO_FILE}"
)

# 让生成的 .h 可被找到
include_directories(${GENERATED_DIR})

# ---- 服务端可执行文件 ----
add_executable(chat_server
    chat_server.cc
    ${GENERATED_DIR}/chat.pb.cc
    ${GENERATED_DIR}/chat.grpc.pb.cc
)
target_link_libraries(chat_server PRIVATE
    gRPC::grpc++
    protobuf::libprotobuf
)

# ---- 客户端可执行文件 ----
add_executable(chat_client
    chat_client.cc
    ${GENERATED_DIR}/chat.pb.cc
    ${GENERATED_DIR}/chat.grpc.pb.cc
)
target_link_libraries(chat_client PRIVATE
    gRPC::grpc++
    protobuf::libprotobuf
)
