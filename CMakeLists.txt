cmake_minimum_required(VERSION 3.16)
project(pubsub LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)

add_library(pubsub_options INTERFACE)
target_include_directories(pubsub_options INTERFACE include src)
target_compile_options(pubsub_options INTERFACE -Wall -Wextra -Wpedantic)
target_link_libraries(pubsub_options INTERFACE Threads::Threads)

add_executable(pubsub_server src/server.cpp)
target_link_libraries(pubsub_server PRIVATE pubsub_options)

add_executable(pubsub_epoll_server src/epoll_server.cpp)
target_link_libraries(pubsub_epoll_server PRIVATE pubsub_options)

add_executable(pubsub_client src/client.cpp)
target_link_libraries(pubsub_client PRIVATE pubsub_options)

add_executable(pubsub_benchmark benchmark/benchmark.cpp)
target_link_libraries(pubsub_benchmark PRIVATE pubsub_options)
