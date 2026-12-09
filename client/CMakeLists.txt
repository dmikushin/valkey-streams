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
include("${VALKEY_THIRD_PARTY_DIR}/libvalkey-for-cli.cmake")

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

# libvalkey for C and C++ programs. The copy linked into valkey-cli shares
# Valkey's sds and is incomplete on its own, so the installed library is a
# separate build of the same sources with libvalkey's own CMake project and
# defaults (its own sds), installed by libvalkey's install rules: headers,
# static libraries, the CMake package and the pkg-config files.
include(ExternalProject)
# libvalkey names its debug library libvalkeyd.a (CMAKE_DEBUG_POSTFIX "d")
set(LIBVALKEY_EMBEDDED_LIB "${CMAKE_CURRENT_BINARY_DIR}/libvalkey/libvalkey$<$<CONFIG:Debug>:d>.a")
ExternalProject_Add(
    libvalkey_embedded
    SOURCE_DIR "${VALKEY_THIRD_PARTY_DIR}/libvalkey"
    BINARY_DIR "${CMAKE_CURRENT_BINARY_DIR}/libvalkey"
    # libvalkey asks for an old CMake policy version, which CMake reports as deprecated
    CMAKE_ARGS -Wno-deprecated
               -DCMAKE_C_COMPILER=${CMAKE_C_COMPILER}
               -DCMAKE_BUILD_TYPE=${CMAKE_BUILD_TYPE}
               -DCMAKE_INSTALL_PREFIX=${CMAKE_INSTALL_PREFIX}
               -DCMAKE_INSTALL_LIBDIR=${CMAKE_INSTALL_LIBDIR}
               -DBUILD_SHARED_LIBS=OFF
               -DDISABLE_TESTS=ON
               -DENABLE_TLS=$<IF:$<BOOL:${USE_TLS}>,ON,OFF>
    BUILD_BYPRODUCTS "${LIBVALKEY_EMBEDDED_LIB}"
    INSTALL_COMMAND "")
install(CODE "execute_process(COMMAND \"${CMAKE_COMMAND}\" --install \"${CMAKE_CURRENT_BINARY_DIR}/libvalkey\"
                                      --prefix \"\${CMAKE_INSTALL_PREFIX}\" COMMAND_ERROR_IS_FATAL ANY)"
        COMPONENT "libvalkey")

# mailbox-probe: end-to-end check of the mailbox usage (idempotent send, groups,
# redelivery, leases, wake queue, long-poll latency), linked like an embedder
# against the installable libvalkey built above.
find_package(Threads REQUIRED)
add_executable(mailbox-probe "${CMAKE_CURRENT_SOURCE_DIR}/examples/mailbox-probe.c"
                             "${CMAKE_CURRENT_SOURCE_DIR}/../common/src/siphash.c")
add_dependencies(mailbox-probe libvalkey_embedded)
target_include_directories(mailbox-probe PRIVATE "${VALKEY_THIRD_PARTY_DIR}/libvalkey/include")
target_link_libraries(mailbox-probe PRIVATE "${LIBVALKEY_EMBEDDED_LIB}" Threads::Threads
                                            ${VALKEY_CLIENT_LDFLAGS})
set_target_properties(mailbox-probe PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/bin")

# valkey-router: the routing process of a mailbox server (design-docs/hierarchical-routing.md),
# a client of its own server and of its upstream, linked against the installable libvalkey.
add_executable(valkey-router "${CMAKE_CURRENT_SOURCE_DIR}/router/valkey-router.c"
                             "${CMAKE_CURRENT_SOURCE_DIR}/../common/src/siphash.c")
add_dependencies(valkey-router libvalkey_embedded)
target_include_directories(valkey-router PRIVATE "${VALKEY_THIRD_PARTY_DIR}/libvalkey/include")
target_link_libraries(valkey-router PRIVATE "${LIBVALKEY_EMBEDDED_LIB}" Threads::Threads
                                            ${VALKEY_CLIENT_LDFLAGS})
set_target_properties(valkey-router PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/bin")
if (BUILD_SANITIZER)
    foreach (t valkey-router mailbox-probe)
        target_compile_options(${t} PRIVATE ${VALKEY_SANITIZER_CFLAGS})
        target_link_options(${t} PRIVATE ${VALKEY_SANITIZER_LDFLAGS})
    endforeach ()
endif ()
valkey_install_bin(valkey-router)
