cmake_minimum_required(VERSION 3.20)
project(EdgeMQ LANGUAGES CXX)

set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
include(CTest)
option(EDGEMQ_BENCHMARKS "Build MQTT microbenchmarks" OFF)

option(BUILD_LEARNING "Build learning" OFF)
if(BUILD_LEARNING)
  include(cmake/AddSingleCppExecs.cmake)
  add_subdirectory(learning)
endif()

find_package(OpenSSL REQUIRED)
find_package(Threads REQUIRED)

# Apple libc++ 将 std::stop_token / std::jthread 归为实验特性，需显式开启。
if(APPLE AND CMAKE_CXX_COMPILER_ID STREQUAL "AppleClang")
  add_compile_options(-fexperimental-library)
endif()

add_subdirectory(src)

add_executable(mqtt-broker apps/mqtt_broker.cpp)
target_link_libraries(mqtt-broker PRIVATE broker_core)

add_executable(ems-gateway apps/ems_gateway.cpp)
target_link_libraries(ems-gateway PRIVATE ems_gateway)

if(BUILD_TESTING)
    add_subdirectory(tests/unit)
endif()
add_subdirectory(benchmarks)
