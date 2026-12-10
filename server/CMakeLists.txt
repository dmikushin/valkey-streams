cmake_minimum_required(VERSION 3.24)

# The server: valkey-server and its valkey-check-aof / valkey-check-rdb modes.
# Needs common/ and nothing from client/. Built from the top-level
# CMakeLists.txt, or on its own with: cmake -S server -B <dir>
if (CMAKE_CURRENT_SOURCE_DIR STREQUAL CMAKE_SOURCE_DIR)
    set(CMAKE_MODULE_PATH ${CMAKE_MODULE_PATH} "${CMAKE_CURRENT_SOURCE_DIR}/../common/cmake/Modules/")
    include(ValkeyCompiler)
    project("valkey-server")
    include(ValkeySetup)
    add_subdirectory("${CMAKE_CURRENT_SOURCE_DIR}/../common" "${CMAKE_BINARY_DIR}/common")
endif ()

# Options. They are kept in the build directory's CMakeCache.txt; reconfigure with a new -D value to change one.
set(BUILD_MALLOC
    ""
    CACHE STRING "Allocator: jemalloc (default on Linux), libc, tcmalloc, tcmalloc_minimal")
set(USE_SYSTEMD
    ""
    CACHE STRING "systemd supervision support: yes, no; empty to use it when libsystemd is found")
option(USE_LIBBACKTRACE "Use libbacktrace for stack traces with file names and line numbers" OFF)
option(BUILD_UNIT_GTESTS "Build valkey-unit-gtests" OFF)
option(DEBUG_FORCE_DEFRAG "Force active defrag to run, for testing it with any allocator" OFF)

# The server exports its symbols, so that crash reports name the functions in the stack trace
if (UNIX AND NOT APPLE)
    add_valkey_linker_option("-rdynamic")
endif ()

if (NOT BUILD_MALLOC)
    if (APPLE)
        set(BUILD_MALLOC "libc")
    elseif (UNIX)
        set(BUILD_MALLOC "jemalloc")
    endif ()
endif ()

# User may pass different allocator library. Using -DBUILD_MALLOC=<libname>, make sure it is a valid value
if (BUILD_MALLOC)
    if ("${BUILD_MALLOC}" STREQUAL "jemalloc")
        set(MALLOC_LIB "jemalloc")
        set(ALLOCATOR_LIB "jemalloc")
        add_valkey_compiler_options("-DUSE_JEMALLOC")
        set(USE_JEMALLOC 1)
    elseif ("${BUILD_MALLOC}" STREQUAL "libc")
        set(MALLOC_LIB "libc")
    elseif ("${BUILD_MALLOC}" STREQUAL "tcmalloc")
        set(MALLOC_LIB "tcmalloc")
        valkey_pkg_config(libtcmalloc ALLOCATOR_LIB)

        add_valkey_compiler_options("-DUSE_TCMALLOC")
        set(USE_TCMALLOC 1)
    elseif ("${BUILD_MALLOC}" STREQUAL "tcmalloc_minimal")
        set(MALLOC_LIB "tcmalloc_minimal")
        valkey_pkg_config(libtcmalloc_minimal ALLOCATOR_LIB)

        add_valkey_compiler_options("-DUSE_TCMALLOC")
        set(USE_TCMALLOC_MINIMAL 1)
    else ()
        message(FATAL_ERROR "BUILD_MALLOC can be one of: jemalloc, libc, tcmalloc or tcmalloc_minimal")
    endif ()
endif ()

message(STATUS "Server allocator: ${MALLOC_LIB}")

# systemd support: libsystemd is auto-detected unless USE_SYSTEMD=no, and
# USE_SYSTEMD=yes requires it. A static build has no libsystemd: it is
# glibc-only and its sd_notify() is the only use of it.
if (BUILD_STATIC)
    if (USE_SYSTEMD STREQUAL "yes")
        message(FATAL_ERROR "BUILD_STATIC and USE_SYSTEMD=yes are mutually exclusive")
    endif ()
    set(USE_SYSTEMD "no")
endif ()
if (NOT USE_SYSTEMD STREQUAL "no")
    set(BUILD_WITH_SYSTEMD 0)
    if (USE_SYSTEMD STREQUAL "yes")
        set(BUILD_WITH_SYSTEMD 1)
        set(LIBSYSTEMD_LIBS "-lsystemd")
    else ()
        find_package(PkgConfig QUIET)
        if (PKG_CONFIG_FOUND)
            pkg_check_modules(LIBSYSTEMD QUIET libsystemd)
            if (LIBSYSTEMD_FOUND)
                # `pkg-config --libs libsystemd` is `-lsystemd`; the linker line wants
                # the flag form, not the bare library name.
                set(BUILD_WITH_SYSTEMD 1)
                set(LIBSYSTEMD_LIBS "-lsystemd")
            endif ()
        endif ()
    endif ()

    if (BUILD_WITH_SYSTEMD)
        message(STATUS "Building with libsystemd support")
        add_valkey_compiler_options("-DHAVE_LIBSYSTEMD")
        list(APPEND VALKEY_LDFLAGS ${LIBSYSTEMD_LIBS})
    else ()
        message(STATUS "Building without libsystemd support")
    endif ()
endif ()

# Stack traces with file names and line numbers for all functions
if (USE_LIBBACKTRACE)
    message(STATUS "Building with libbacktrace")
    add_valkey_compiler_options("-DUSE_LIBBACKTRACE")
    add_valkey_linker_option("-lbacktrace")
endif ()

# third_party/ is shared by the server and the client.
set(VALKEY_THIRD_PARTY_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../third_party")
if (USE_JEMALLOC)
    # jemalloc's own CMake build (third_party/jemalloc, a submodule), configured as
    # the server has always used it: --with-jemalloc-prefix=je_ --with-lg-quantum=3
    # (more small size classes, which suit Valkey's data structures)
    # --disable-cache-oblivious --disable-cxx --enable-static --disable-shared.
    # These are requirements of the server, hence FORCE.
    set(JEMALLOC_PREFIX "je_" CACHE STRING "" FORCE)
    set(JEMALLOC_LG_QUANTUM "3" CACHE STRING "" FORCE)
    set(JEMALLOC_CACHE_OBLIVIOUS OFF CACHE BOOL "" FORCE)
    set(JEMALLOC_CXX OFF CACHE BOOL "" FORCE)
    set(JEMALLOC_STATIC ON CACHE BOOL "" FORCE)
    set(JEMALLOC_SHARED OFF CACHE BOOL "" FORCE)
    add_subdirectory("${VALKEY_THIRD_PARTY_DIR}/jemalloc" "${VALKEY_BINARY_DIR}/jemalloc" EXCLUDE_FROM_ALL)
    # The generated jemalloc/jemalloc.h, for every server and common source
    include_directories($<TARGET_PROPERTY:jemalloc,INTERFACE_INCLUDE_DIRECTORIES>)
    # allocator_defrag.h enables active defragmentation only for the jemalloc the
    # server is built with (it relies on experimental.utilization); the vendored
    # copy used to define this in its jemalloc.h, the submodule is unmodified.
    add_valkey_compiler_options("-DVALKEY_VENDORED_JEMALLOC=1")
endif ()

# fmtargs.h is kept in the source tree; its generated part is refreshed from generate-fmtargs.py
add_custom_command(
    OUTPUT ${CMAKE_CURRENT_BINARY_DIR}/fmtargs_generated
    DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/utils/generate-fmtargs.py
    COMMAND sed '/Everything/,$$d' fmtargs.h > fmtargs.h.tmp
    COMMAND ${PYTHON_EXE} ${CMAKE_CURRENT_SOURCE_DIR}/utils/generate-fmtargs.py >> fmtargs.h.tmp
    COMMAND mv fmtargs.h.tmp fmtargs.h
    COMMAND touch ${CMAKE_CURRENT_BINARY_DIR}/fmtargs_generated
    WORKING_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}/src")
add_custom_target(generate_fmtargs_h DEPENDS ${CMAKE_CURRENT_BINARY_DIR}/fmtargs_generated)

# release.h and commands.def of the server, generated into its build directory
set(VALKEY_SERVER_GENERATED_DIR "${CMAKE_CURRENT_BINARY_DIR}/generated")
valkey_generate_headers(server "${VALKEY_SERVER_GENERATED_DIR}")

# valkey-server source files, besides the common ones
set(VALKEY_SERVER_SRCS
    ${CMAKE_CURRENT_SOURCE_DIR}/src/acl.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/allocator_defrag.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/aof.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/bgiteration.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/bio.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/blocked.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/childinfo.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/commands.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/config.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/connection.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/db.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/debug.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/defrag.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/evict.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/expire.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/fifo.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/forkless.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/intset.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/kvstore.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/lazyfree.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/listpack.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/localtime.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/lrulfu.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/lzf_c.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/lzf_d.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/memtest.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/multi.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/mutexqueue.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/networking.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/object.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/rax.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/rdb.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/rio.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/server.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/setcpuaffinity.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/setproctitle.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/sha1.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/socket.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/syscheck.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/t_stream.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/t_string.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/threads_mngr.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/timeout.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/tls.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/unix.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/valkey-check-aof.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/valkey-check-rdb.c
    ${CMAKE_CURRENT_SOURCE_DIR}/src/vector.c)

add_subdirectory(src)
add_subdirectory(deploy)
