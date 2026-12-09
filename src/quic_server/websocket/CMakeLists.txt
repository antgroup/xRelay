# One TLS implementation in the process: use Relay's pinned BoringSSL.
get_filename_component(RELAY_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/../../.." ABSOLUTE)
# The root dependency preparation exports the pinned source into this tree.
set(LWS_SOURCE_DIR "${RELAY_ROOT}/build_deps/libwebsockets-src")
if(NOT EXISTS "${LWS_SOURCE_DIR}/CMakeLists.txt")
    message(FATAL_ERROR "Run ./scripts/prepare_libwebsockets.sh before configuring")
endif()
set(LWS_WITH_BORINGSSL ON CACHE BOOL "" FORCE)
set(LWS_MAX_SMP 32 CACHE STRING "Maximum WSS service threads" FORCE)
set(LWS_OPENSSL_INCLUDE_DIRS "${RELAY_ROOT}/third_party/boringssl/include" CACHE PATH "" FORCE)
set(LWS_OPENSSL_LIBRARIES
    "${RELAY_ROOT}/third_party/boringssl/build/libssl.a;${RELAY_ROOT}/third_party/boringssl/build/libcrypto.a;stdc++;pthread"
    CACHE STRING "" FORCE)
set(LWS_WITH_SHARED OFF CACHE BOOL "" FORCE)
set(LWS_WITH_STATIC ON CACHE BOOL "" FORCE)
set(LWS_WITHOUT_TESTAPPS ON CACHE BOOL "" FORCE)
set(LWS_WITHOUT_CLIENT ON CACHE BOOL "" FORCE)
set(LWS_WITH_HTTP2 OFF CACHE BOOL "" FORCE)
set(LWS_WITH_HTTP3 OFF CACHE BOOL "" FORCE)
set(LWS_WITH_SECURE_STREAMS OFF CACHE BOOL "" FORCE)
set(LWS_WITH_SYS_ASYNC_DNS OFF CACHE BOOL "" FORCE)
set(LWS_WITH_ZLIB OFF CACHE BOOL "" FORCE)
set(LWS_WITH_HL OFF CACHE BOOL "" FORCE) # Relay does not use syntax highlighting
set(LWS_WITHOUT_EXTENSIONS ON CACHE BOOL "" FORCE)
set(LWS_WITH_EVLIB_PLUGINS OFF CACHE BOOL "" FORCE)
set(LWS_WITH_EXPORT_LWSTARGETS OFF CACHE BOOL "" FORCE)
set(LWS_WITH_BINDTODEVICE OFF CACHE BOOL "" FORCE) # listenAddr is an IP address
add_subdirectory("${LWS_SOURCE_DIR}" "${RELAY_ROOT}/build_deps/libwebsockets-build" EXCLUDE_FROM_ALL)
# libwebsockets conditionally adds a public struct field under !__STRICT_ANSI__.
# Match Relay's strict C++17 ABI by building LWS in strict C11 mode too.
set_target_properties(websockets PROPERTIES POSITION_INDEPENDENT_CODE ON
    C_STANDARD 11 C_STANDARD_REQUIRED ON C_EXTENSIONS OFF)
target_compile_definitions(websockets PRIVATE _GNU_SOURCE)
# GCC 9 warns about integer promotion in the context-size log in LWS 5.1.0.
target_compile_options(websockets PRIVATE $<$<C_COMPILER_ID:GNU>:-Wno-error=sign-conversion>)

add_library(relay_websocket STATIC
    LwsReactorAdapter.cpp WebSocketTransport.cpp WebSocketCodec.cpp)
set_target_properties(relay_websocket PROPERTIES POSITION_INDEPENDENT_CODE ON)
target_include_directories(relay_websocket PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}")
target_link_libraries(relay_websocket PUBLIC reactor websockets)
