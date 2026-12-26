find_package(Threads REQUIRED)
set(CMAKE_CXX_STANDARD 17)
set(ROOT ${CMAKE_CURRENT_SOURCE_DIR}/../..)
set(XQUIC_SOURCE_DIR ${ROOT}/build_deps/xquic-src CACHE PATH "Prepared public xquic source")
set(XQUIC_BUILD_DIR ${ROOT}/build_deps/xquic-build CACHE PATH "Public xquic build")
set(BORINGSSL_ROOT ${ROOT}/third_party/boringssl CACHE PATH "BoringSSL source and build")
set(CLIENT_ASAN_DEFAULT OFF)
if(EXISTS "${XQUIC_BUILD_DIR}/CMakeCache.txt")
    file(STRINGS "${XQUIC_BUILD_DIR}/CMakeCache.txt" XQUIC_ASAN_FLAGS
        REGEX "^CMAKE_C_FLAGS:STRING=.*fsanitize=address")
    if(XQUIC_ASAN_FLAGS)
        set(CLIENT_ASAN_DEFAULT ON)
    endif()
endif()
option(ENABLE_ASAN "Enable AddressSanitizer for MoQ test clients" ${CLIENT_ASAN_DEFAULT})
if(ENABLE_ASAN)
    include("${CMAKE_CURRENT_LIST_DIR}/../../cmake/AsanExecutable.cmake")
    add_compile_options(-fsanitize=address -fno-omit-frame-pointer)
    add_link_options(-fsanitize=address)
endif()
add_library(moq_test_client STATIC ${CMAKE_CURRENT_LIST_DIR}/MoqTestClient.cpp
    ${ROOT}/src/protocol/MoqCodec.cpp ${ROOT}/src/util/Logger.cpp)
target_include_directories(moq_test_client PUBLIC
    ${CMAKE_CURRENT_LIST_DIR}
    ${ROOT}/src
    ${ROOT}/third_party/json
    ${ROOT}/third_party/spdlog/include ${XQUIC_SOURCE_DIR}/include
    ${XQUIC_SOURCE_DIR}/include/xquic)
target_link_libraries(moq_test_client PUBLIC
    ${XQUIC_BUILD_DIR}/libxquic-static.a
    ${BORINGSSL_ROOT}/build/libssl.a ${BORINGSSL_ROOT}/build/libcrypto.a
    Threads::Threads ${CMAKE_DL_LIBS} m)
