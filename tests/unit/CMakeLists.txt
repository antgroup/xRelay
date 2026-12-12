cmake_minimum_required(VERSION 3.13)
project(relay_tests C CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Keep the function and line information needed by ASAN stack traces without
# retaining full interactive-debugging data.
set(CMAKE_CXX_FLAGS "-g1 -gz=zlib -O0 -Wall -fno-omit-frame-pointer")
set(CMAKE_C_FLAGS "-g1 -gz=zlib -O0 -Wall -fno-omit-frame-pointer")

# Command-line arguments take precedence; environment variables provide defaults.
set(RELAY_TEST_ASAN_DEFAULT OFF)
set(ASAN_ENV "$ENV{ENABLE_ASAN}")
string(TOUPPER "${ASAN_ENV}" ASAN_ENV_UPPER)
if(ASAN_ENV_UPPER STREQUAL "ON" OR ASAN_ENV_UPPER STREQUAL "1" OR ASAN_ENV_UPPER STREQUAL "YES")
    set(RELAY_TEST_ASAN_DEFAULT ON)
endif()
option(ENABLE_ASAN "Build Relay tests with AddressSanitizer" ${RELAY_TEST_ASAN_DEFAULT})
option(ENABLE_COVERAGE "Build Relay tests with gcov coverage instrumentation" OFF)

if(ENABLE_ASAN)
    include("${CMAKE_CURRENT_LIST_DIR}/../../cmake/AsanExecutable.cmake")
    message(STATUS "AddressSanitizer is ENABLED")
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fsanitize=address -fsanitize-address-use-after-scope")
    set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=address -fsanitize-address-use-after-scope")
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fsanitize=address")
endif()

if(ENABLE_COVERAGE)
    message(STATUS "Coverage instrumentation is ENABLED")
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} --coverage")
    set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} --coverage")
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} --coverage")
endif()

set(PROJECT_ROOT ${CMAKE_CURRENT_SOURCE_DIR}/../..)

set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
set(BUILD_GMOCK OFF CACHE BOOL "" FORCE)
add_subdirectory(
    ${PROJECT_ROOT}/third_party/gtest
    ${CMAKE_BINARY_DIR}/third_party/gtest
    EXCLUDE_FROM_ALL
)

find_package(Threads REQUIRED)
include(CTest)
include(GoogleTest)

set(RELAY_TEST_INCLUDE_DIRS
    ${PROJECT_ROOT}/third_party
    ${PROJECT_ROOT}
    ${PROJECT_ROOT}/src
    ${PROJECT_ROOT}/src/quic_server
    ${PROJECT_ROOT}/src/quic_server/reactor
    ${PROJECT_ROOT}/src/common
    ${PROJECT_ROOT}/src/util/config
    ${PROJECT_ROOT}/src/util/json
    ${PROJECT_ROOT}/src/util/logger
    ${PROJECT_ROOT}/src/util/moq
    ${PROJECT_ROOT}/third_party/spdlog/include
    ${PROJECT_ROOT}/third_party/boringssl/include
    ${PROJECT_ROOT}/build_deps/xquic-src
    ${PROJECT_ROOT}/build_deps/xquic-src/include
    ${PROJECT_ROOT}/build_deps/xquic-src/include/xquic
)

# Compile production sources shared by multiple test executables only once.
add_library(relay_test_logger_objects OBJECT
    ${PROJECT_ROOT}/src/util/logger/MoqLogger.cpp
)
target_include_directories(relay_test_logger_objects PRIVATE ${RELAY_TEST_INCLUDE_DIRS})

add_executable(relay_protocol_tests
    FetchControlTest.cpp
    BizCodecTest.cpp
    MoqWireTest.cpp
    SubscribeUpdateCodecTest.cpp
    NamespaceControlCodecTest.cpp
    MediaObjectCodecTest.cpp
    ${PROJECT_ROOT}/src/MoqMessage.cpp
    ${PROJECT_ROOT}/src/MoqWire.cpp
    ${PROJECT_ROOT}/src/biz/MoqBizParser.cpp
    ${PROJECT_ROOT}/src/MoqStream.cpp
    ${PROJECT_ROOT}/src/quic_server/util/Util.cpp
    ${PROJECT_ROOT}/src/biz/MoqTrackNameUtil.cpp
    $<TARGET_OBJECTS:relay_test_logger_objects>
)

set(RELAY_GTEST_TARGETS
    relay_protocol_tests
)

foreach(target IN LISTS RELAY_GTEST_TARGETS)
    target_include_directories(${target} PRIVATE ${RELAY_TEST_INCLUDE_DIRS})
    target_link_libraries(${target} PRIVATE GTest::gtest_main Threads::Threads)
endforeach()

target_link_libraries(relay_protocol_tests PRIVATE
    ${PROJECT_ROOT}/third_party/boringssl/build/libssl.a
    ${PROJECT_ROOT}/third_party/boringssl/build/libcrypto.a
)

if(BUILD_TESTING)
    gtest_discover_tests(relay_protocol_tests
        TEST_PREFIX "protocol."
        PROPERTIES LABELS "unit-protocol" TIMEOUT 60
    )
endif()

message(STATUS "Added protocol GoogleTest executable with CTest discovery")
