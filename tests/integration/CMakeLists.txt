cmake_minimum_required(VERSION 3.13)
project(relay_integration_tests C CXX)
include(CTest)
find_package(Threads REQUIRED)
set(CMAKE_CXX_STANDARD 17)
set(ROOT ${CMAKE_CURRENT_SOURCE_DIR}/../..)
set(XQUIC_SOURCE_DIR ${ROOT}/build_deps/xquic-src CACHE PATH "Prepared public xquic source")
set(XQUIC_BUILD_DIR ${ROOT}/build_deps/xquic-build CACHE PATH "Public xquic build")
set(BORINGSSL_ROOT ${ROOT}/third_party/boringssl CACHE PATH "BoringSSL source and build")
set(SMOKE_ASAN_DEFAULT OFF)
if(EXISTS "${XQUIC_BUILD_DIR}/CMakeCache.txt")
    file(STRINGS "${XQUIC_BUILD_DIR}/CMakeCache.txt" XQUIC_ASAN_FLAGS
        REGEX "^CMAKE_C_FLAGS:STRING=.*fsanitize=address")
    if(XQUIC_ASAN_FLAGS)
        set(SMOKE_ASAN_DEFAULT ON)
    endif()
endif()
option(ENABLE_ASAN "Enable AddressSanitizer for the smoke client" ${SMOKE_ASAN_DEFAULT})
if(ENABLE_ASAN)
    include("${CMAKE_CURRENT_LIST_DIR}/../../cmake/AsanExecutable.cmake")
    add_compile_options(-fsanitize=address -fno-omit-frame-pointer)
    add_link_options(-fsanitize=address)
endif()
add_executable(stress_pubsub_client StressPubSubClient.cpp
    ${ROOT}/src/MoqMessage.cpp ${ROOT}/src/MoqWire.cpp ${ROOT}/src/util/logger/MoqLogger.cpp)
target_include_directories(stress_pubsub_client PRIVATE
    ${ROOT}/src ${ROOT}/src/common ${ROOT}/src/quic_server
    ${ROOT}/src/util/moq ${ROOT}/src/util/json ${ROOT}/src/util/logger
    ${ROOT}/third_party/spdlog/include ${XQUIC_SOURCE_DIR}/include
    ${XQUIC_SOURCE_DIR}/include/xquic)
target_link_libraries(stress_pubsub_client PRIVATE
    ${XQUIC_BUILD_DIR}/libxquic-static.a
    ${BORINGSSL_ROOT}/build/libssl.a ${BORINGSSL_ROOT}/build/libcrypto.a
    Threads::Threads ${CMAKE_DL_LIBS} m)

if(BUILD_TESTING)
    set(RELAY_INTEGRATION_SERVER_ADDR 127.0.0.1 CACHE STRING "Relay address")
    set(RELAY_INTEGRATION_SERVER_PORT 8800 CACHE STRING "Relay port")
    set(RELAY_INTEGRATION_DURATION 10 CACHE STRING "Transfer seconds")
    math(EXPR TEST_TIMEOUT "${RELAY_INTEGRATION_DURATION} + 25")
    add_test(NAME integration.StressPubSubE2E COMMAND stress_pubsub_client
        -a ${RELAY_INTEGRATION_SERVER_ADDR} -p ${RELAY_INTEGRATION_SERVER_PORT}
        -d ${RELAY_INTEGRATION_DURATION})
    set_tests_properties(integration.StressPubSubE2E PROPERTIES
        LABELS "integration;smoke"
        RUN_SERIAL TRUE TIMEOUT ${TEST_TIMEOUT})
    add_test(NAME integration.WebTransportPubSubE2E COMMAND stress_pubsub_client
        -w -a ${RELAY_INTEGRATION_SERVER_ADDR} -p ${RELAY_INTEGRATION_SERVER_PORT}
        -d ${RELAY_INTEGRATION_DURATION})
    set_tests_properties(integration.WebTransportPubSubE2E PROPERTIES
        LABELS "integration;smoke;webtransport"
        RUN_SERIAL TRUE TIMEOUT ${TEST_TIMEOUT})
    add_test(NAME integration.SubgroupLifecycle COMMAND stress_pubsub_client
        -l -a ${RELAY_INTEGRATION_SERVER_ADDR} -p ${RELAY_INTEGRATION_SERVER_PORT})
    add_test(NAME integration.FetchCancel COMMAND stress_pubsub_client
        -f -a ${RELAY_INTEGRATION_SERVER_ADDR} -p ${RELAY_INTEGRATION_SERVER_PORT})
    set_tests_properties(integration.FetchCancel integration.SubgroupLifecycle PROPERTIES LABELS integration RUN_SERIAL TRUE TIMEOUT 35)
    option(RELAY_TEST_LOCAL_SHARDS "Test the isolated two-shard loopback Relay" OFF)
    if(RELAY_TEST_LOCAL_SHARDS)
        find_package(Python3 REQUIRED COMPONENTS Interpreter)
        foreach(transport IN ITEMS Quic WebTransport)
            set(flags "")
            if(transport STREQUAL "WebTransport")
                set(flags --webtransport)
            endif()
            add_test(NAME integration.${transport}NatRebinding COMMAND ${Python3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/transport/TestNatRebinding.py
                --client $<TARGET_FILE:stress_pubsub_client> --port ${RELAY_INTEGRATION_SERVER_PORT} ${flags})
        endforeach()
        add_test(NAME integration.CrossShardResumption COMMAND stress_pubsub_client -r
            -a ${RELAY_INTEGRATION_SERVER_ADDR} -p ${RELAY_INTEGRATION_SERVER_PORT})
        set_tests_properties(integration.QuicNatRebinding integration.WebTransportNatRebinding
            integration.CrossShardResumption PROPERTIES LABELS integration RUN_SERIAL TRUE TIMEOUT 60)
    endif()
endif()
