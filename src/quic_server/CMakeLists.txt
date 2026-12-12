cmake_minimum_required(VERSION 3.13)
project(quic_server)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

INCLUDE_DIRECTORIES(
    ${XQUIC_SOURCE_DIR}/
    ${XQUIC_SOURCE_DIR}/include
    ${XQUIC_SOURCE_DIR}/include/xquic
    ${PROJECT_SOURCE_DIR}/../../third_party/spdlog/include
    ${PROJECT_SOURCE_DIR}/../../third_party/boringssl/include
    ${PROJECT_SOURCE_DIR}/../util/
    ${PROJECT_SOURCE_DIR}/util/
    ${PROJECT_SOURCE_DIR}/../util/moq/
    ${PROJECT_SOURCE_DIR}/reactor/)
LINK_DIRECTORIES(
    ${PROJECT_SOURCE_DIR}/../../third_party/boringssl/build)

add_subdirectory(reactor)
add_subdirectory(websocket)

SET(QSERVICE_SRC
        QServer.cpp
        QClient.cpp
        QService.cpp
        io/UdpServer.cpp
        websocket/WebSocketServer.cpp
        websocket/WebSocketConnection.cpp
        MConnection.cpp
        ../MoqStream.cpp
        ../MoqMessage.cpp
        ../MoqWire.cpp
        QuicStream.h
        util/Socket.cpp
        util/Util.cpp
        xquic/XQuicServer.h
        xquic/XQuicClient.h
        xquic/XQuicClientConnection.cpp
        ../util/logger/MoqLogger.cpp)

add_library(QService SHARED ${QSERVICE_SRC} )

add_executable(native_moq_client ../../tests/integration/transport/NativeMoqClient.cpp)
target_link_libraries(native_moq_client PRIVATE QService relay_websocket)

# ======================= Demo program (retained) =======================
SET(QSERVICE_DEMO
        Main.cpp)

add_executable(QServiceDemo ${QSERVICE_DEMO})

if(ENABLE_ASAN)
    target_compile_options(QServiceDemo PRIVATE -fsanitize=address -fno-omit-frame-pointer)
    target_link_options(QServiceDemo PRIVATE -fsanitize=address)
endif()

set(BSSL_DIR ${PROJECT_SOURCE_DIR}/../../third_party/boringssl/build)

# The upstream shared library's export list omits the raw QUIC stream direction
# APIs. Link the archive to use the APIs declared in the upstream headers.
target_link_libraries(QService PUBLIC relay_websocket PRIVATE
    ${XQUIC_BUILD_DIR}/libxquic-static.a
    ${BSSL_DIR}/libssl.a ${BSSL_DIR}/libcrypto.a
    Threads::Threads reactor ${CMAKE_DL_LIBS} m)

TARGET_LINK_LIBRARIES(QServiceDemo QService)
