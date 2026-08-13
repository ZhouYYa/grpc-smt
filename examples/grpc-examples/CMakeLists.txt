# =============================================================================
# 顶层 CMakeLists.txt - gRPC 四种 RPC 模式示例项目
# =============================================================================
# 项目结构:
#   grpc-examples/
#   ├── thread_pool.hpp        (共享: C++17 线程池)
#   ├── console_util.hpp       (共享: Windows UTF-8 终端)
#   ├── file_upload/           (客户端流式: 大文件分块上传)
#   ├── log_stream/            (服务端流式: 实时日志推送)
#   ├── config_query/          (Unary 一元RPC: 配置查询与更新)
#   └── bidi_chat/             (双向流式: 实时双向通信)
#
# 构建步骤:
#   cmake -B build -S . -G "Visual Studio 18 2026" -A x64 ^
#         -DCMAKE_TOOLCHAIN_FILE=D:/vcpkg/scripts/buildsystems/vcpkg.cmake
#   cmake --build build --config Release
# =============================================================================

cmake_minimum_required(VERSION 3.20)
project(grpc-examples LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(MSVC)
    add_compile_options(/utf-8)
endif()

find_package(Protobuf CONFIG REQUIRED)
find_package(gRPC CONFIG REQUIRED)

# 共享头文件目录
include_directories(${CMAKE_CURRENT_SOURCE_DIR})

# 4 个子项目，各自独立
add_subdirectory(file_upload)
add_subdirectory(log_stream)
add_subdirectory(config_query)
add_subdirectory(bidi_chat)
