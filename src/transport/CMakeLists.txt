cmake_minimum_required(VERSION 3.13)
project(transport)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

INCLUDE_DIRECTORIES(
    ${XQUIC_SOURCE_DIR}/
    ${XQUIC_SOURCE_DIR}/include
    ${XQUIC_SOURCE_DIR}/include/xquic
    ${PROJECT_SOURCE_DIR}/../../third_party/spdlog/include
    ${PROJECT_SOURCE_DIR}/../../third_party/boringssl/include
    ${PROJECT_SOURCE_DIR}/..)
LINK_DIRECTORIES(
    ${PROJECT_SOURCE_DIR}/../../third_party/boringssl/build)

add_subdirectory(reactor)
add_subdirectory(websocket)

SET(TRANSPORT_SOURCES
        quic/QuicServer.cpp
        quic/QuicClient.cpp
        Transport.cpp
        io/UdpServer.cpp
        websocket/WebSocketServer.cpp
        websocket/WebSocketConnection.cpp
        Connection.cpp
        ../protocol/MoqStream.cpp
        ../protocol/MoqCodec.cpp
        quic/QuicStream.h
        io/Socket.cpp
        ../util/Util.cpp
        quic/XQuicServer.h
        quic/XQuicClient.h
        quic/XQuicClientConnection.cpp
        ../util/Logger.cpp)

add_library(QService SHARED ${TRANSPORT_SOURCES} )

add_executable(native_moq_client ../../tests/integration/transport/NativeMoqClient.cpp)
target_link_libraries(native_moq_client PRIVATE QService relay_websocket)

# ======================= Demo program (retained) =======================
SET(TRANSPORT_DEMO_SOURCES
        ../../examples/TransportDemo.cpp)

add_executable(QServiceDemo ${TRANSPORT_DEMO_SOURCES})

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
