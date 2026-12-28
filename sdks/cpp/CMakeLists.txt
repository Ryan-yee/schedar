cmake_minimum_required(VERSION 3.16)
project(schedar_cpp_sdk LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

find_package(Threads REQUIRED)

# Pure header-only core unit tests (no gRPC required).
enable_testing()
add_executable(schedar_sdk_tests tests/test_sdk.cpp)
target_include_directories(schedar_sdk_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
add_test(NAME schedar_sdk_tests COMMAND schedar_sdk_tests)

# Optional full gRPC worker target when protobuf and gRPC++ are available.
option(SCHEDAR_BUILD_GRPC "Build gRPC worker library and conformance binary" ON)
if(SCHEDAR_BUILD_GRPC)
    # Prefer Protobuf's own CMake config package first so modern Protobuf (with upb targets)
    # matches gRPCConfig.cmake's `find_dependency(Protobuf CONFIG)`, falling back to CMake's
    # FindProtobuf module on distros (e.g., Debian/Ubuntu apt) that only ship module support.
    find_package(Protobuf CONFIG QUIET)
    if(NOT Protobuf_FOUND)
        find_package(Protobuf REQUIRED)
    endif()
    find_package(gRPC CONFIG REQUIRED)

    set(PROTO_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../../proto/schedar/worker/v1")
    set(PROTO_FILE "${PROTO_DIR}/worker.proto")
    set(GEN_DIR "${CMAKE_CURRENT_BINARY_DIR}/generated")
    file(MAKE_DIRECTORY "${GEN_DIR}")

    set(PROTO_SRCS "${GEN_DIR}/worker.pb.cc")
    set(PROTO_HDRS "${GEN_DIR}/worker.pb.h")
    set(GRPC_SRCS "${GEN_DIR}/worker.grpc.pb.cc")
    set(GRPC_HDRS "${GEN_DIR}/worker.grpc.pb.h")

    find_program(GRPC_CPP_PLUGIN grpc_cpp_plugin REQUIRED)
    add_custom_command(
        OUTPUT "${PROTO_SRCS}" "${PROTO_HDRS}" "${GRPC_SRCS}" "${GRPC_HDRS}"
        COMMAND protobuf::protoc
            --cpp_out="${GEN_DIR}"
            --grpc_out="${GEN_DIR}"
            --plugin=protoc-gen-grpc="${GRPC_CPP_PLUGIN}"
            -I "${PROTO_DIR}"
            "${PROTO_FILE}"
        DEPENDS "${PROTO_FILE}"
    )

    add_library(schedar_sdk src/worker.cpp "${PROTO_SRCS}" "${GRPC_SRCS}")
    target_include_directories(schedar_sdk
        PUBLIC
            ${CMAKE_CURRENT_SOURCE_DIR}/include
            ${GEN_DIR}
    )
    target_link_libraries(schedar_sdk
        PUBLIC
            gRPC::grpc++
            protobuf::libprotobuf
            Threads::Threads
    )

    add_executable(schedar_conformance_worker examples/conformance_worker.cpp)
    target_link_libraries(schedar_conformance_worker PRIVATE schedar_sdk)

    include(GNUInstallDirs)
    install(
        TARGETS schedar_sdk
        ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
        LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    )
    install(
        DIRECTORY include/schedar
        DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    )
endif()
