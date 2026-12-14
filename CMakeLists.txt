cmake_minimum_required(VERSION 3.20)
project(EdgeMQ LANGUAGES CXX)
set(CMAKE_CXX_EXTENSIONS OFF)

add_library(edgemq_net INTERFACE)
target_compile_features(edgemq_net INTERFACE cxx_std_20)
target_include_directories(edgemq_net INTERFACE cpp)

include(CTest)
find_package(OpenSSL REQUIRED)
find_package(Threads REQUIRED)
add_library(broker_core
    cpp/broker/codec.cpp cpp/broker/acl.cpp cpp/broker/config.cpp cpp/broker/connection.cpp
    cpp/broker/metrics.cpp cpp/broker/mqtt.cpp cpp/broker/persistence.cpp
    cpp/broker/retained.cpp cpp/broker/session.cpp cpp/broker/subscription.cpp
    cpp/broker/server.cpp cpp/broker/topic_trie.cpp cpp/net/socket.cpp cpp/net/poller.cpp cpp/net/event_loop.cpp)
target_include_directories(broker_core PUBLIC cpp/broker)
target_compile_options(broker_core PRIVATE -Wall -Wextra -Wpedantic)
target_link_libraries(broker_core PUBLIC edgemq_net OpenSSL::SSL OpenSSL::Crypto Threads::Threads)
add_library(ems_gateway cpp/ems/gateway.cpp)
target_link_libraries(ems_gateway PUBLIC broker_core)
add_executable(ems-gateway cpp/ems/main.cpp)
target_link_libraries(ems-gateway PRIVATE ems_gateway)
add_executable(mqtt-broker cpp/broker/main.cpp)
target_link_libraries(mqtt-broker PRIVATE broker_core)

if(BUILD_TESTING)
    find_package(GTest 1.12 QUIET)
    if(NOT GTest_FOUND)
        include(FetchContent)
        if(POLICY CMP0135)
            cmake_policy(SET CMP0135 NEW)
        endif()
        set(BUILD_GMOCK OFF CACHE BOOL "Build GoogleMock")
        set(INSTALL_GTEST OFF CACHE BOOL "Install GoogleTest")
        FetchContent_Declare(googletest
            URL https://github.com/google/googletest/archive/03597a01ee50ed33e9dfd640b249b4be3799d395.zip)
        FetchContent_MakeAvailable(googletest)
    endif()

    include(GoogleTest)
    add_executable(broker_tests
        cpp/tests/reactor_test.cpp cpp/tests/socket_test.cpp cpp/tests/broker_test.cpp cpp/tests/codec_test.cpp)
    target_link_libraries(broker_tests PRIVATE ems_gateway GTest::gtest_main)
    target_compile_options(broker_tests PRIVATE -Wall -Wextra -Wpedantic)
    gtest_discover_tests(broker_tests PROPERTIES TIMEOUT 10)
endif()

option(EDGEMQ_BENCHMARKS "Build MQTT microbenchmarks" OFF)
if(EDGEMQ_BENCHMARKS)
    find_package(benchmark 1.7 CONFIG QUIET)
    if(NOT benchmark_FOUND)
        include(FetchContent)
        if(POLICY CMP0135)
            cmake_policy(SET CMP0135 NEW)
        endif()
        set(BENCHMARK_ENABLE_TESTING OFF CACHE BOOL "Build benchmark's own tests")
        set(BENCHMARK_ENABLE_INSTALL OFF CACHE BOOL "Install benchmark")
        FetchContent_Declare(benchmark
            URL https://github.com/google/benchmark/archive/refs/tags/v1.8.3.tar.gz)
        FetchContent_MakeAvailable(benchmark)
    endif()
    add_executable(broker_bench cpp/bench/broker_bench.cpp)
    target_link_libraries(broker_bench PRIVATE broker_core benchmark::benchmark_main)
endif()

add_executable(throughput EXCLUDE_FROM_ALL cpp/bench/throughput.cpp)
target_link_libraries(throughput PRIVATE broker_core)
