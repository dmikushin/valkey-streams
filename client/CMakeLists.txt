cmake_minimum_required(VERSION 3.24)

# The client: valkey-cli, and libvalkey, the C library that programs embed to
# talk to the server. Needs common/ and nothing from server/. Built from the
# top-level CMakeLists.txt, or on its own with: cmake -S client -B <dir>
if (CMAKE_CURRENT_SOURCE_DIR STREQUAL CMAKE_SOURCE_DIR)
    set(CMAKE_MODULE_PATH ${CMAKE_MODULE_PATH} "${CMAKE_CURRENT_SOURCE_DIR}/../common/cmake/Modules/")
    include(ValkeyCompiler)
    project("valkey-client")
    include(ValkeySetup)
    add_subdirectory("${CMAKE_CURRENT_SOURCE_DIR}/../common" "${CMAKE_BINARY_DIR}/common")
endif ()

# third_party/ is shared by the server and the client. libvalkey and linenoise
# keep their own compiler flags.
set(VALKEY_THIRD_PARTY_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../third_party")
include("${VALKEY_THIRD_PARTY_DIR}/libvalkey.cmake")

set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} ${VALKEY_CFLAGS}")
message(STATUS "Client CFLAGS: ${CMAKE_C_FLAGS}")

# release.h and commands.def (the command hints) of the client, generated into its build directory
set(VALKEY_CLIENT_GENERATED_DIR "${CMAKE_CURRENT_BINARY_DIR}/generated")
valkey_generate_headers(client "${VALKEY_CLIENT_GENERATED_DIR}")

# valkey-cli uses libc malloc: the common code is compiled without an allocator define
valkey_common_library(valkey_common_client "${VALKEY_CLIENT_GENERATED_DIR}" client_release_header)

# Target: valkey-cli
set(VALKEY_CLI_SRCS
    ${CMAKE_CURRENT_SOURCE_DIR}/src/cli_commands.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/cli_common.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/serverassert.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/valkey-cli.c)
list(APPEND CLI_LIBS "linenoise")
list(APPEND CLI_LIBS "valkey::valkey")
if (USE_TLS)
    list(APPEND CLI_LIBS "valkey::valkey_tls")
endif ()
list(APPEND CLI_LIBS "valkey_common_client")
get_valkey_linker_option(VALKEY_CLIENT_LDFLAGS)
valkey_build_and_install_bin(valkey-cli "${VALKEY_CLI_SRCS}" "${VALKEY_CLIENT_LDFLAGS}" "${CLI_LIBS}")
target_include_directories(valkey-cli PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src"
                                              "${VALKEY_THIRD_PARTY_DIR}/libvalkey/include"
                                              "${VALKEY_THIRD_PARTY_DIR}/linenoise")
add_dependencies(valkey-cli client_commands_def)

if (VALKEY_RELEASE_BUILD)
    # Enable LTO for Release build
    set_property(TARGET valkey-cli PROPERTY INTERPROCEDURAL_OPTIMIZATION TRUE)
endif ()
if (BUILD_SANITIZER)
    target_compile_options(valkey-cli PRIVATE ${VALKEY_SANITIZER_CFLAGS})
    target_link_options(valkey-cli PRIVATE ${VALKEY_SANITIZER_LDFLAGS})
endif ()

# Client programs on libvalkey (linked like valkey-cli: libvalkey with
# Valkey's common code and its sds).
find_package(Threads REQUIRED)
set(VALKEY_CLIENT_PROGRAM_LIBS valkey::valkey valkey_common_client Threads::Threads)

# mailbox-probe (client/tools): end-to-end check and measurement of the mailbox usage (idempotent send, groups,
# redelivery, leases, wake queue, long-poll latency).
add_executable(mailbox-probe "${CMAKE_CURRENT_SOURCE_DIR}/tools/mailbox-probe.c"
                             "${CMAKE_CURRENT_SOURCE_DIR}/src/serverassert.c")
target_include_directories(mailbox-probe PRIVATE "${VALKEY_THIRD_PARTY_DIR}/libvalkey/include")
target_link_libraries(mailbox-probe PRIVATE ${VALKEY_CLIENT_PROGRAM_LIBS} ${VALKEY_CLIENT_LDFLAGS})
set_target_properties(mailbox-probe PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${VALKEY_BINARY_DIR}/bin")

# Monocypher (third_party/monocypher): Ed25519 verification of agent-key
# leases in valkey-router, SHA-512 of the lease token hash in the router and
# libvstreams, signing in the C++ tests and examples. Not part of the server.
add_library(monocypher STATIC "${VALKEY_THIRD_PARTY_DIR}/monocypher/monocypher.c"
                              "${VALKEY_THIRD_PARTY_DIR}/monocypher/monocypher-ed25519.c")
target_include_directories(monocypher PUBLIC "${VALKEY_THIRD_PARTY_DIR}/monocypher")
# GCC's -Warray-bounds reports reads past 32-byte arrays in the inlined
# SHA-512 update of ed25519 signing (monocypher-ed25519.c:84, :224); the
# loops are bounded by message_size, which GCC does not track through the
# inlining. Unmodified upstream code: silence that one warning here.
target_compile_options(monocypher PRIVATE -Wno-array-bounds)
if (BUILD_SANITIZER)
    target_compile_options(monocypher PRIVATE ${VALKEY_SANITIZER_CFLAGS})
endif ()

# valkey-router: the routing process of a mailbox server (design-docs/hierarchical-routing.md),
# a client of its own server and of its upstream. router-cxx-skeleton keeps the
# reviewable module boundaries independently compilable.
add_library(router-cxx-skeleton OBJECT
    "${CMAKE_CURRENT_SOURCE_DIR}/router/router.cpp"
    "${CMAKE_CURRENT_SOURCE_DIR}/router/stream.cpp"
    "${CMAKE_CURRENT_SOURCE_DIR}/router/routing.cpp"
    "${CMAKE_CURRENT_SOURCE_DIR}/router/crypto.cpp"
    "${CMAKE_CURRENT_SOURCE_DIR}/router/leases.cpp"
    "${CMAKE_CURRENT_SOURCE_DIR}/router/agent_requests.cpp"
    "${CMAKE_CURRENT_SOURCE_DIR}/router/wakes.cpp"
    "${CMAKE_CURRENT_SOURCE_DIR}/router/radio_control.cpp"
    "${CMAKE_CURRENT_SOURCE_DIR}/router/sweep.cpp")
target_compile_features(router-cxx-skeleton PRIVATE cxx_std_20)
target_compile_options(router-cxx-skeleton PRIVATE -Wall -Wextra -Wpedantic)
target_include_directories(router-cxx-skeleton PRIVATE "${VALKEY_THIRD_PARTY_DIR}/libvalkey/include")

find_package(GTest QUIET)
if (GTest_FOUND)
    add_executable(radio-control-tests
        "${CMAKE_CURRENT_SOURCE_DIR}/router/tests/radio_control_test.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/router/radio_control.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/router/router.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/router/stream.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/router/sweep.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/src/serverassert.c")
    target_compile_features(radio-control-tests PRIVATE cxx_std_20)
    target_compile_options(radio-control-tests PRIVATE -ffunction-sections -fdata-sections)
    target_link_options(radio-control-tests PRIVATE -Wl,--gc-sections)
    target_include_directories(radio-control-tests PRIVATE
        "${CMAKE_CURRENT_SOURCE_DIR}/router"
        "${VALKEY_THIRD_PARTY_DIR}/libvalkey/include")
    target_link_libraries(radio-control-tests PRIVATE GTest::gtest_main monocypher
        ${VALKEY_CLIENT_PROGRAM_LIBS} ${VALKEY_CLIENT_LDFLAGS})
    set_target_properties(radio-control-tests PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${VALKEY_BINARY_DIR}/bin")
    add_executable(router-unit-tests
        "${CMAKE_CURRENT_SOURCE_DIR}/router/tests/agent_requests_test.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/router/tests/crypto_test.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/router/tests/radio_control_test.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/router/tests/router_test.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/router/tests/routing_test.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/router/tests/sweep_test.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/router/tests/sweep_phase2_test.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/router/tests/wakes_test.cpp"
        $<TARGET_OBJECTS:router-cxx-skeleton>
        "${CMAKE_CURRENT_SOURCE_DIR}/src/serverassert.c")
    target_compile_features(router-unit-tests PRIVATE cxx_std_20)
    target_compile_options(router-unit-tests PRIVATE -ffunction-sections -fdata-sections)
    target_link_options(router-unit-tests PRIVATE -Wl,--gc-sections)
    target_include_directories(router-unit-tests PRIVATE
        "${CMAKE_CURRENT_SOURCE_DIR}/router"
        "${VALKEY_THIRD_PARTY_DIR}/libvalkey/include")
    target_link_libraries(router-unit-tests PRIVATE GTest::gtest_main monocypher
        ${VALKEY_CLIENT_PROGRAM_LIBS} ${VALKEY_CLIENT_LDFLAGS})
    set_target_properties(router-unit-tests PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${VALKEY_BINARY_DIR}/bin")
    add_executable(router-leases-tests
        "${CMAKE_CURRENT_SOURCE_DIR}/router/tests/leases_test.cpp")
    target_compile_features(router-leases-tests PRIVATE cxx_std_20)
    target_include_directories(router-leases-tests PRIVATE
        "${CMAKE_CURRENT_SOURCE_DIR}/router"
        "${VALKEY_THIRD_PARTY_DIR}/libvalkey/include")
    target_link_libraries(router-leases-tests PRIVATE GTest::gtest_main monocypher)
    set_target_properties(router-leases-tests PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${VALKEY_BINARY_DIR}/bin")
    add_executable(router-stream-tests "${CMAKE_CURRENT_SOURCE_DIR}/router/tests/stream_test.cpp")
    target_compile_features(router-stream-tests PRIVATE cxx_std_20)
    target_include_directories(router-stream-tests PRIVATE
        "${CMAKE_CURRENT_SOURCE_DIR}/router"
        "${VALKEY_THIRD_PARTY_DIR}/libvalkey/include")
    target_link_libraries(router-stream-tests PRIVATE GTest::gtest_main)
    set_target_properties(router-stream-tests PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${VALKEY_BINARY_DIR}/bin")
    if (BUILD_SANITIZER)
        foreach (t router-unit-tests router-leases-tests radio-control-tests router-stream-tests)
            target_compile_options(${t} PRIVATE ${VALKEY_SANITIZER_CFLAGS})
            target_link_options(${t} PRIVATE ${VALKEY_SANITIZER_LDFLAGS})
        endforeach ()
    endif ()
endif ()

add_executable(valkey-router
    "${CMAKE_CURRENT_SOURCE_DIR}/router/main.cpp"
    $<TARGET_OBJECTS:router-cxx-skeleton>
    "${CMAKE_CURRENT_SOURCE_DIR}/src/serverassert.c")
target_compile_features(valkey-router PRIVATE cxx_std_20)
target_include_directories(valkey-router PRIVATE "${VALKEY_THIRD_PARTY_DIR}/libvalkey/include")
target_link_libraries(valkey-router PRIVATE monocypher ${VALKEY_CLIENT_PROGRAM_LIBS} ${VALKEY_CLIENT_LDFLAGS})
set_target_properties(valkey-router PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${VALKEY_BINARY_DIR}/bin")
if (BUILD_SANITIZER)
    foreach (t valkey-router mailbox-probe)
        target_compile_options(${t} PRIVATE ${VALKEY_SANITIZER_CFLAGS})
        target_link_options(${t} PRIVATE ${VALKEY_SANITIZER_LDFLAGS})
    endforeach ()
endif ()
valkey_install_bin(valkey-router)

# The C++ interface and its examples. Off for a build without a C++ compiler
# for the target (e.g. the static preset with musl-gcc, which wraps only gcc).
option(BUILD_CLIENT_CXX "Build the C++ interface (vstreams) and its examples" ON)
if (BUILD_CLIENT_CXX)
    enable_language(CXX)
    add_subdirectory(cpp)
endif ()
