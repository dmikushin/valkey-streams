# Included by client/CMakeLists.txt: the copy of libvalkey (third_party/libvalkey,
# a submodule) that valkey-cli links, and linenoise.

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
# valkey-cli shares Valkey's sds (common/src) with libvalkey, so this copy of
# libvalkey is built without its own sds and is only linked into valkey-cli.
# The libvalkey that is installed for C/C++ programs is a separate, complete
# build of the same sources (see client/CMakeLists.txt).
set(SDS_INCLUDE_DIR ${VALKEY_COMMON_INCLUDE_DIR})
add_subdirectory("${VALKEY_THIRD_PARTY_DIR}/libvalkey" "${CMAKE_CURRENT_BINARY_DIR}/libvalkey-for-cli-build" EXCLUDE_FROM_ALL)
# Keep this incomplete copy out of the build's lib/ directory, where it could be
# mistaken for the library to link programs against.
set_target_properties(valkey PROPERTIES ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/libvalkey-for-cli")
if (TARGET valkey_tls)
    set_target_properties(valkey_tls PROPERTIES ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/libvalkey-for-cli")
endif ()
add_subdirectory("${VALKEY_THIRD_PARTY_DIR}/linenoise" "${CMAKE_CURRENT_BINARY_DIR}/linenoise")

# Clear any cached variables passed to libvalkey from the cache
unset(BUILD_SHARED_LIBS CACHE)
unset(DISABLE_TESTS CACHE)
unset(ENABLE_TLS CACHE)
