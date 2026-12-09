# Included by client/CMakeLists.txt: libvalkey (third_party/libvalkey, a
# submodule) for the client programs (valkey-cli, valkey-router,
# mailbox-probe), added once with add_subdirectory, and linenoise.

# Set libvalkey options. We need to disable the defaults set in the OPTION(..) we do this by setting them in the CACHE
set(BUILD_SHARED_LIBS
    OFF
    CACHE BOOL "Build shared libraries")
set(DISABLE_TESTS
    ON
    CACHE BOOL "If tests should be compiled or not")
if (USE_TLS)
    message(STATUS "Building valkey_tls")
    set(ENABLE_TLS
        ON
        CACHE BOOL "If TLS support should be compiled or not")
endif ()
# The client programs link Valkey's common code (common/src), which has its own
# sds; libvalkey is therefore built against that sds (SDS_INCLUDE_DIR), as
# upstream Valkey builds it, so that one sds implementation and one allocator
# (zmalloc) serve both. Built this way the library is not complete on its own
# (it needs common's sds), so it is linked into our programs and not installed:
# a C or C++ program that wants libvalkey builds the submodule on its own
# (cmake -S third_party/libvalkey), which gives the complete library with its
# own sds.
set(SDS_INCLUDE_DIR ${VALKEY_COMMON_INCLUDE_DIR})
# libvalkey 0.5.0 declares cmake_minimum_required(VERSION 3.7.0), which CMake 4
# reports as deprecated; it builds unchanged with the 3.10 policies.
set(CMAKE_POLICY_VERSION_MINIMUM 3.10)
add_subdirectory("${VALKEY_THIRD_PARTY_DIR}/libvalkey" "${CMAKE_CURRENT_BINARY_DIR}/libvalkey" EXCLUDE_FROM_ALL)
# Keep it out of the build's lib/ directory, where it could be mistaken for a
# library to link programs against.
set_target_properties(valkey PROPERTIES ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/libvalkey")
if (TARGET valkey_tls)
    set_target_properties(valkey_tls PROPERTIES ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/libvalkey")
endif ()
add_subdirectory("${VALKEY_THIRD_PARTY_DIR}/linenoise" "${CMAKE_CURRENT_BINARY_DIR}/linenoise")

unset(CMAKE_POLICY_VERSION_MINIMUM)

# Clear any cached variables passed to libvalkey from the cache
unset(BUILD_SHARED_LIBS CACHE)
unset(DISABLE_TESTS CACHE)
unset(ENABLE_TLS CACHE)
