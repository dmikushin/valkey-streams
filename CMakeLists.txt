cmake_minimum_required(VERSION 3.24)

# Must be done first
if (APPLE)
    # Force clang compiler on macOS
    find_program(CLANGPP "clang++")
    find_program(CLANG "clang")
    if (CLANG AND CLANGPP)
        message(STATUS "Found ${CLANGPP}, ${CLANG}")
        set(CMAKE_CXX_COMPILER ${CLANGPP})
        set(CMAKE_C_COMPILER ${CLANG})
    endif ()
endif ()

# Options. They are kept in the build directory's CMakeCache.txt; reconfigure with a new -D value to change one.
set(BUILD_TLS
    "no"
    CACHE STRING "Build with TLS support: yes, no")
set(BUILD_MALLOC
    ""
    CACHE STRING "Allocator: jemalloc (default on Linux), libc, tcmalloc, tcmalloc_minimal")
set(BUILD_SANITIZER
    ""
    CACHE STRING "Build with a sanitizer: address, thread, undefined")
set(USE_SYSTEMD
    ""
    CACHE STRING "systemd supervision support: yes, no; empty to use it when libsystemd is found")
option(USE_LIBBACKTRACE "Use libbacktrace for stack traces with file names and line numbers" OFF)
option(BUILD_UNIT_GTESTS "Build valkey-unit-gtests" OFF)
option(DEBUG_FORCE_DEFRAG "Force active defrag to run, for testing it with any allocator" OFF)

set(CMAKE_MODULE_PATH ${CMAKE_MODULE_PATH} "${CMAKE_SOURCE_DIR}/cmake/Modules/")
project("valkey")
include(GNUInstallDirs)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_C_EXTENSIONS ON)

include(ValkeySetup)
add_subdirectory(src)

# Include the packaging module
include(Packaging)

# Clear cached variables from the cache
unset(CLANGPP CACHE)
unset(CLANG CACHE)
