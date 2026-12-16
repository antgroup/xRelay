cmake_minimum_required(VERSION 3.13)
project(reactor_linux CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Threads REQUIRED)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

# Static library
add_library(reactor STATIC
    Reactor.cpp
    ReactorLinux.h
)

target_include_directories(reactor PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}
)

# Linux requires pthread (thread/pthread_setname_np).
target_link_libraries(reactor PUBLIC Threads::Threads)
