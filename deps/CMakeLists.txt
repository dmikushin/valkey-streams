if (USE_JEMALLOC)
    add_subdirectory(jemalloc)
endif ()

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
# Let libvalkey use sds provided by valkey.
set(SDS_INCLUDE_DIR ${CMAKE_SOURCE_DIR}/src)

# Only valkey-cli links libvalkey, statically: none of its headers, libraries or
# CMake package files belong in an installation.
add_subdirectory(libvalkey EXCLUDE_FROM_ALL)
add_subdirectory(linenoise)

# Clear any cached variables passed to libvalkey from the cache
unset(BUILD_SHARED_LIBS CACHE)
unset(DISABLE_TESTS CACHE)
unset(ENABLE_TLS CACHE)
