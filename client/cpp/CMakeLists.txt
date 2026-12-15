# vstreams: the C++ interface (C++17) of valkey-streams, a static library on
# libvalkey, and the numbered examples that introduce it step by step.
# Included from client/CMakeLists.txt when BUILD_CLIENT_CXX is ON.

add_library(vstreams STATIC
    "${CMAKE_CURRENT_SOURCE_DIR}/src/connection.cpp"
    "${CMAKE_CURRENT_SOURCE_DIR}/src/lease.cpp"
    "${CMAKE_CURRENT_SOURCE_DIR}/src/mailbox.cpp"
    "${CMAKE_CURRENT_SOURCE_DIR}/src/radio.cpp"
    "${CMAKE_CURRENT_SOURCE_DIR}/src/agent_mail.cpp"
    # the assertion handler of the common code, which valkey-cli has in its own sources
    "${CMAKE_CURRENT_SOURCE_DIR}/../src/serverassert.c")
target_compile_features(vstreams PUBLIC cxx_std_17)
set_target_properties(vstreams PROPERTIES CXX_EXTENSIONS OFF)
target_compile_options(vstreams PRIVATE -Wall -Wextra -Wpedantic)
target_include_directories(vstreams PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/include"
                                    PRIVATE "${VALKEY_THIRD_PARTY_DIR}/libvalkey/include")
# libvalkey as linked into the other client programs, with Valkey's common
# code (its sds, and the SipHash of the idempotency keys). CMake archives the
# common objects into libvstreams.a, but libvalkey.a, which comes after it on
# the link line, needs common's sds too; a static archive is not searched
# again, so programs also link the common objects themselves: VSTREAMS_LIBS.
target_link_libraries(vstreams PUBLIC valkey::valkey valkey_common_client)
# Valkey's common sha256.c (in valkey_common_client) for the lease token hash
# (agent_mail::lease_token_hash): ACL #<hash> is SHA-256 of the password.
target_include_directories(vstreams PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/../../common/src")
set(VSTREAMS_LIBS vstreams valkey::valkey valkey_common_client)

set(VSTREAMS_EXAMPLES 01-hello 02-stream 03-consumer-group 04-long-poll 05-lease 06-idempotent-send 07-redelivery 08-agent)
find_package(Threads REQUIRED)
foreach (example ${VSTREAMS_EXAMPLES})
    set(target "vstreams-example-${example}")
    add_executable(${target} "${CMAKE_CURRENT_SOURCE_DIR}/../examples/cpp/${example}.cpp")
    target_compile_options(${target} PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-Wall -Wextra -Wpedantic>)
    target_link_libraries(${target} PRIVATE ${VSTREAMS_LIBS} monocypher Threads::Threads ${VALKEY_CLIENT_LDFLAGS})
    target_include_directories(${target} PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/tests")
    set_target_properties(${target} PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${VALKEY_BINARY_DIR}/bin")
    if (BUILD_SANITIZER)
        target_compile_options(${target} PRIVATE ${VALKEY_SANITIZER_CFLAGS})
        target_link_options(${target} PRIVATE ${VALKEY_SANITIZER_LDFLAGS})
    endif ()
endforeach ()
if (BUILD_SANITIZER)
    target_compile_options(vstreams PRIVATE ${VALKEY_SANITIZER_CFLAGS})
endif ()

# Edge cases of the interface (run by server/tests/integration/cpp-examples.tcl).
# Keep the shared gateway contract beside the test binary so an out-of-tree or
# relocated test run does not depend on the source tree's relative layout.
configure_file("${CMAKE_CURRENT_SOURCE_DIR}/../../design-docs/contracts/agent-mail-v2.json"
               "${VALKEY_BINARY_DIR}/bin/agent-mail-v2.json" COPYONLY)
add_executable(vstreams-selftest "${CMAKE_CURRENT_SOURCE_DIR}/tests/vstreams-selftest.cpp")
target_compile_options(vstreams-selftest PRIVATE -Wall -Wextra -Wpedantic)
target_link_libraries(vstreams-selftest PRIVATE ${VSTREAMS_LIBS} monocypher ${VALKEY_CLIENT_LDFLAGS})
target_include_directories(vstreams-selftest PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/../../common/src")
set_target_properties(vstreams-selftest PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${VALKEY_BINARY_DIR}/bin")
if (BUILD_SANITIZER)
    target_compile_options(vstreams-selftest PRIVATE ${VALKEY_SANITIZER_CFLAGS})
    target_link_options(vstreams-selftest PRIVATE ${VALKEY_SANITIZER_LDFLAGS})
endif ()

# The radio interface against a routed tree (run by server/tests/integration/router.tcl)
add_executable(vstreams-radio-test "${CMAKE_CURRENT_SOURCE_DIR}/tests/vstreams-radio-test.cpp")
target_compile_options(vstreams-radio-test PRIVATE -Wall -Wextra -Wpedantic)
target_link_libraries(vstreams-radio-test PRIVATE ${VSTREAMS_LIBS} monocypher ${VALKEY_CLIENT_LDFLAGS})
set_target_properties(vstreams-radio-test PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${VALKEY_BINARY_DIR}/bin")
if (BUILD_SANITIZER)
    target_compile_options(vstreams-radio-test PRIVATE ${VALKEY_SANITIZER_CFLAGS})
    target_link_options(vstreams-radio-test PRIVATE ${VALKEY_SANITIZER_LDFLAGS})
endif ()
