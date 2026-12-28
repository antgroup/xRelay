cmake_minimum_required(VERSION 3.13)
project(relay LANGUAGES C CXX)

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Debug CACHE STRING "Build type" FORCE)
endif()
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
add_compile_options(-Wall -fno-omit-frame-pointer)
option(ENABLE_ASAN "Build with AddressSanitizer" OFF)
if(ENABLE_ASAN)
    include("${CMAKE_CURRENT_LIST_DIR}/cmake/AsanExecutable.cmake")
    add_compile_options(-fsanitize=address -fsanitize-address-use-after-scope)
    add_link_options(-fsanitize=address)
endif()
include(CTest)
find_package(Threads REQUIRED)
# Scope libconfig's generic upstream options to this dependency.
function(add_bundled_libconfig)
    set(CMAKE_POLICY_DEFAULT_CMP0077 NEW)
    set(BUILD_SHARED_LIBS OFF)
    set(BUILD_TESTS OFF)
    set(BUILD_EXAMPLES OFF)
    set(BUILD_CXX ON)
    add_subdirectory(third_party/libconfig EXCLUDE_FROM_ALL)
endfunction()
add_bundled_libconfig()

set(XQUIC_SOURCE_DIR "${PROJECT_SOURCE_DIR}/build_deps/xquic-src" CACHE PATH "Exported xquic source")
set(XQUIC_BUILD_DIR "${PROJECT_SOURCE_DIR}/build_deps/xquic-build" CACHE PATH "xquic build")
if(NOT EXISTS "${XQUIC_SOURCE_DIR}/include/xquic/xqc_webtransport.h")
    message(FATAL_ERROR "Run ./build.sh to prepare and build the pinned xquic")
endif()

INCLUDE_DIRECTORIES(
    ${PROJECT_SOURCE_DIR}/third_party
    ${XQUIC_SOURCE_DIR}/include
    ${XQUIC_SOURCE_DIR}/
    ${XQUIC_SOURCE_DIR}/include/xquic
    ${PROJECT_SOURCE_DIR}/third_party/spdlog/include
    ${PROJECT_SOURCE_DIR}/third_party/boringssl/include
    ${PROJECT_SOURCE_DIR}/src

    ${PROJECT_SOURCE_DIR}/third_party/json
)
LINK_DIRECTORIES(
    ${PROJECT_SOURCE_DIR}/third_party/boringssl/build
)

# Use a consistent SSL library path.
set(SSL_BUILD_DIR ${PROJECT_SOURCE_DIR}/third_party/boringssl/build)

# Check that xquic uses the BoringSSL build inside the Relay project.
set(XQUIC_CMAKE_CACHE ${XQUIC_BUILD_DIR}/CMakeCache.txt)
set(EXPECTED_SSL_PATH "${PROJECT_SOURCE_DIR}/third_party/boringssl")
if(EXISTS ${XQUIC_CMAKE_CACHE})
    # Check the possible SSL path variables.
    file(STRINGS ${XQUIC_CMAKE_CACHE} XQUIC_SSL_PATH REGEX "^(SSL_PATH|xquic.*_LIB_DEPENDS|SSL_LIBRARY_STATIC|CRYPTO_LIBRARY_STATIC)")
    # Check for the BoringSSL path inside the Relay project.
    string(FIND "${XQUIC_SSL_PATH}" "${EXPECTED_SSL_PATH}" SSL_PATH_CORRECT)
    if(SSL_PATH_CORRECT EQUAL -1)
        # The expected path is missing; an external BoringSSL build may be in use.
        message(FATAL_ERROR
            "xquic TLS dependency does not match ${EXPECTED_SSL_PATH}. "
            "Run ./build.sh to reconfigure the pinned public dependencies. "
            "Found: ${XQUIC_SSL_PATH}")
    endif()
    message(STATUS "xquic SSL configuration check passed: using ${EXPECTED_SSL_PATH}")
endif()
# Regenerate Version.c on every build to keep the Git SHA and build time current.
add_custom_target(generate_version ALL
    COMMAND ${CMAKE_COMMAND} -E make_directory "${CMAKE_CURRENT_BINARY_DIR}/generated"
    COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/scripts/version.sh "${CMAKE_CURRENT_BINARY_DIR}/generated/Version.c"
    WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
    COMMENT "Generating Version.c from release and source metadata"
    BYPRODUCTS ${CMAKE_CURRENT_BINARY_DIR}/generated/Version.c
)

set(MOQ_SOURCES
    ${PROJECT_SOURCE_DIR}/src/relay/Relay.cpp
    ${PROJECT_SOURCE_DIR}/src/relay/NamespaceTree.cpp
    ${PROJECT_SOURCE_DIR}/src/relay/Session.cpp
    ${PROJECT_SOURCE_DIR}/src/relay/RequestManager.cpp
    ${PROJECT_SOURCE_DIR}/src/relay/biz/BizCodec.cpp
    ${PROJECT_SOURCE_DIR}/src/relay/biz/BizChannel.cpp
    ${PROJECT_SOURCE_DIR}/src/relay/biz/BizSession.cpp
    ${PROJECT_SOURCE_DIR}/src/relay/biz/BizTrack.cpp
    ${PROJECT_SOURCE_DIR}/src/relay/Track.cpp
    ${PROJECT_SOURCE_DIR}/src/relay/biz/BizTrackNameUtil.cpp
    ${PROJECT_SOURCE_DIR}/src/RelayConfig.cpp
    ${CMAKE_CURRENT_BINARY_DIR}/generated/Version.c
    ${PROJECT_SOURCE_DIR}/third_party/json/cJSON.c
    ${PROJECT_SOURCE_DIR}/third_party/json/CJsonObject.cpp
    ${PROJECT_SOURCE_DIR}/src/util/TaskRunner.cpp
)

add_subdirectory(src/transport)


add_executable(relay ${MOQ_SOURCES} ${PROJECT_SOURCE_DIR}/src/Main.cpp)
add_dependencies(relay generate_version)

# Add link options specifically to the relay target when ASAN is enabled.
if(ENABLE_ASAN)
    target_compile_options(relay PRIVATE -fsanitize=address -fno-omit-frame-pointer)
    target_link_options(relay PRIVATE -fsanitize=address)
endif()

TARGET_LINK_LIBRARIES(relay QService ${SSL_BUILD_DIR}/libssl.a ${SSL_BUILD_DIR}/libcrypto.a Threads::Threads reactor config++)

# In-process lifecycle regression tests use production Relay sources and fake
# transport boundaries. Explicit target only; not part of the default build.
if(BUILD_TESTING)
    set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
    set(BUILD_GMOCK OFF CACHE BOOL "" FORCE)
    add_subdirectory(third_party/gtest ${CMAKE_BINARY_DIR}/lifecycle_gtest EXCLUDE_FROM_ALL)
    add_executable(relay_lifecycle_tests EXCLUDE_FROM_ALL
        ${MOQ_SOURCES}
        ${PROJECT_SOURCE_DIR}/tests/unit/RelayConfigTest.cpp
        ${PROJECT_SOURCE_DIR}/tests/unit/StandaloneRelayTest.cpp
        ${PROJECT_SOURCE_DIR}/tests/unit/ReactorTimerTest.cpp
        ${PROJECT_SOURCE_DIR}/tests/unit/WebSocketTransportTest.cpp
        ${PROJECT_SOURCE_DIR}/tests/unit/WebSocketProtocolTest.cpp
        ${PROJECT_SOURCE_DIR}/tests/unit/TransportQueueTest.cpp
        ${PROJECT_SOURCE_DIR}/tests/unit/WebSocketSmpTest.cpp
    )
    add_dependencies(relay_lifecycle_tests generate_version)
    get_target_property(RELAY_LIFECYCLE_LIBRARIES relay LINK_LIBRARIES)
    target_link_libraries(relay_lifecycle_tests ${RELAY_LIFECYCLE_LIBRARIES} GTest::gtest_main)
    # Inject EINTR on a selected eventfd without adding a production test hook.
    target_link_options(relay_lifecycle_tests PRIVATE -Wl,--wrap=eventfd_write)
    # Inspect callback and timer state without adding test-only APIs.
    set_source_files_properties(tests/unit/StandaloneRelayTest.cpp tests/unit/ReactorTimerTest.cpp
        PROPERTIES COMPILE_OPTIONS "-fno-access-control")
    include(GoogleTest)
    gtest_discover_tests(relay_lifecycle_tests
        TEST_PREFIX "lifecycle."
        PROPERTIES LABELS "unit-lifecycle" TIMEOUT 60
    )
endif()
