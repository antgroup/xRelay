cmake_minimum_required(VERSION 3.13)
project(relay_integration_tests C CXX)
include(CTest)
include(../common/MoqTestClient.cmake)
add_executable(stress_pubsub_client StressPubSubClient.cpp)
target_link_libraries(stress_pubsub_client PRIVATE moq_test_client)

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
