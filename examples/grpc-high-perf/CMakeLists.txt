cmake_minimum_required(VERSION 3.20)
project(grpc-high-perf LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(MSVC)
    add_compile_options(/utf-8)
    add_compile_options(/EHsc)
endif()

find_package(Protobuf CONFIG REQUIRED)
find_package(gRPC CONFIG REQUIRED)

message(STATUS "protoc: ${Protobuf_PROTOC_EXECUTABLE}")

set(PROTO_FILE ${CMAKE_CURRENT_SOURCE_DIR}/echo.proto)
set(GENERATED_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
file(MAKE_DIRECTORY ${GENERATED_DIR})

set(GENERATED_FILES
    ${GENERATED_DIR}/echo.pb.cc
    ${GENERATED_DIR}/echo.pb.h
    ${GENERATED_DIR}/echo.grpc.pb.cc
    ${GENERATED_DIR}/echo.grpc.pb.h
)

add_custom_command(
    OUTPUT ${GENERATED_FILES}
    COMMAND ${Protobuf_PROTOC_EXECUTABLE}
        --proto_path=${CMAKE_CURRENT_SOURCE_DIR}
        --cpp_out=${GENERATED_DIR}
        --grpc_out=${GENERATED_DIR}
        --plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>
        ${PROTO_FILE}
    DEPENDS ${PROTO_FILE}
    COMMENT "Generating gRPC code from echo.proto"
)

include_directories(${GENERATED_DIR})
include_directories(${CMAKE_CURRENT_SOURCE_DIR})

# ---- 异步服务端 ----
add_executable(async_server
    async_server.cc
    ${GENERATED_DIR}/echo.pb.cc
    ${GENERATED_DIR}/echo.grpc.pb.cc
)
target_link_libraries(async_server PRIVATE
    gRPC::grpc++
    protobuf::libprotobuf
)

# ---- 异步客户端 ----
add_executable(async_client
    async_client.cc
    ${GENERATED_DIR}/echo.pb.cc
    ${GENERATED_DIR}/echo.grpc.pb.cc
)
target_link_libraries(async_client PRIVATE
    gRPC::grpc++
    protobuf::libprotobuf
)

# ---- 同步服务端 ----
add_executable(sync_server
    sync_server.cc
    ${GENERATED_DIR}/echo.pb.cc
    ${GENERATED_DIR}/echo.grpc.pb.cc
)
target_link_libraries(sync_server PRIVATE
    gRPC::grpc++
    protobuf::libprotobuf
)

# ---- 同步客户端 ----
add_executable(sync_client
    sync_client.cc
    ${GENERATED_DIR}/echo.pb.cc
    ${GENERATED_DIR}/echo.grpc.pb.cc
)
target_link_libraries(sync_client PRIVATE
    gRPC::grpc++
    protobuf::libprotobuf
)
