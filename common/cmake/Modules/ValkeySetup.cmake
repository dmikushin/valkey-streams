# Settings shared by the server and the client builds: output directories,
# build type, compiler and linker flags, TLS and sanitizers. Each of the
# top-level, server/ and client/ CMakeLists.txt includes this once.

# Everything installs under its own prefix, next to anything else on the host
# (the systemd units in server/deploy name the programs by this path). Set
# before GNUInstallDirs computes the full install paths from it. Only when
# valkey-streams is the project being built: a project that embeds it with
# add_subdirectory (e.g. dario, for its client library) keeps its own prefix.
if (PROJECT_IS_TOP_LEVEL AND CMAKE_INSTALL_PREFIX_INITIALIZED_TO_DEFAULT)
    set(CMAKE_INSTALL_PREFIX
        "/opt/valkey-streams"
        CACHE PATH "Install prefix" FORCE)
endif ()

include(CheckIncludeFiles)
include(GNUInstallDirs)
include(ProcessorCount)
include(Utils)

# Options. They are kept in the build directory's CMakeCache.txt; reconfigure with a new -D value to change one.
set(BUILD_TLS
    "no"
    CACHE STRING "Build with TLS support: yes, no")
set(BUILD_SANITIZER
    ""
    CACHE STRING "Build with a sanitizer: address, thread, undefined")
option(BUILD_STATIC "Link the programs with no dynamic loader and no shared libraries" OFF)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_C_EXTENSIONS ON)

# The build directory of valkey-streams: the top of the build tree when it is
# built on its own, its own subdirectory when another project embeds it, so
# that bin/, lib/ and the generated files stay inside it.
set(VALKEY_BINARY_DIR "${PROJECT_BINARY_DIR}")
set(CMAKE_LIBRARY_OUTPUT_DIRECTORY "${VALKEY_BINARY_DIR}/lib")
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY "${VALKEY_BINARY_DIR}/bin")
set(CMAKE_ARCHIVE_OUTPUT_DIRECTORY "${VALKEY_BINARY_DIR}/lib")

# Generate compile_commands.json file for IDEs code completion support
set(CMAKE_EXPORT_COMPILE_COMMANDS 1)

processorcount(VALKEY_PROCESSOR_COUNT)
message(STATUS "Processor count: ${VALKEY_PROCESSOR_COUNT}")

# Installed executables will have this permissions
set(VALKEY_EXE_PERMISSIONS
    OWNER_EXECUTE
    OWNER_WRITE
    OWNER_READ
    GROUP_EXECUTE
    GROUP_READ
    WORLD_EXECUTE
    WORLD_READ)

set(VALKEY_CFLAGS "")
set(VALKEY_LDFLAGS "")

# ----------------------------------------------------
# Helper functions & macros
# ----------------------------------------------------
macro (add_valkey_compiler_options value)
    set(VALKEY_CFLAGS "${VALKEY_CFLAGS} ${value}")
endmacro ()

macro (add_valkey_linker_option value)
    list(APPEND VALKEY_LDFLAGS ${value})
endmacro ()

macro (get_valkey_linker_option return_value)
    list(JOIN VALKEY_LDFLAGS " " ${value} ${return_value})
endmacro ()

set(IS_FREEBSD 0)
if (CMAKE_SYSTEM_NAME MATCHES "^.*BSD$|DragonFly")
    message(STATUS "Building for FreeBSD compatible system")
    set(IS_FREEBSD 1)
    include_directories("/usr/local/include")
    add_valkey_compiler_options("-DUSE_BACKTRACE")
endif ()

# Helper function for creating symbolic link so that: link -> source
macro (valkey_create_symlink source link)
  add_custom_command(
    TARGET ${source} POST_BUILD
    COMMAND ${CMAKE_COMMAND} -E create_symlink
            "$<TARGET_FILE_NAME:${source}>"
            "$<TARGET_FILE_DIR:${source}>/${link}"
    VERBATIM
  )
endmacro ()

# Install a binary
macro (valkey_install_bin target)
    install(
        TARGETS ${target}
        DESTINATION ${CMAKE_INSTALL_BINDIR}
        PERMISSIONS ${VALKEY_EXE_PERMISSIONS}
        COMPONENT "valkey")
endmacro ()

# Helper function that defines, builds and installs `target`
macro (valkey_build_and_install_bin target sources ld_flags libs)
    add_executable(${target} ${sources})

    # Place this line last to ensure that ${ld_flags} is placed last on the linker line
    target_link_libraries(${target} PRIVATE ${libs} ${ld_flags})
    if (USE_TLS)
        # Add required libraries needed for TLS
        target_link_libraries(${target} PRIVATE OpenSSL::SSL OpenSSL::Crypto)
    endif ()

    if (IS_FREEBSD)
        target_link_libraries(${target} PRIVATE execinfo)
    endif ()

    valkey_install_bin(${target})
endmacro ()

# Release is the default build type: -O3 with link time optimization. An
# embedding project's build type is its own business.
if (PROJECT_IS_TOP_LEVEL AND NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE
        "Release"
        CACHE STRING "Build type" FORCE)
endif ()

# Determine if we are building in Release or Debug mode
if (CMAKE_BUILD_TYPE MATCHES Debug OR CMAKE_BUILD_TYPE MATCHES DebugFull)
    set(VALKEY_DEBUG_BUILD 1)
    set(VALKEY_RELEASE_BUILD 0)
    message(STATUS "Building in debug mode")
else ()
    set(VALKEY_DEBUG_BUILD 0)
    set(VALKEY_RELEASE_BUILD 1)
    message(STATUS "Building in release mode")
endif ()

# CMAKE_C_FLAGS_RELEASE carries -DNDEBUG, which compiles out the plain assert()
# used by valkey-cli. Release builds keep assertions.
string(REPLACE "-DNDEBUG" "" CMAKE_C_FLAGS_RELEASE "${CMAKE_C_FLAGS_RELEASE}")

# ----------------------------------------------------
# Helper functions - end
# ----------------------------------------------------

# ----------------------------------------------------
# Build options (tls et al)
# ----------------------------------------------------

# TLS support
if (BUILD_TLS)
    valkey_parse_build_option(${BUILD_TLS} USE_TLS)
    if (USE_TLS EQUAL 1)
        # Only search for OpenSSL if needed
        find_package(OpenSSL REQUIRED)
        message(STATUS "OpenSSL include dir: ${OPENSSL_INCLUDE_DIR}")
        message(STATUS "OpenSSL libraries: ${OPENSSL_LIBRARIES}")
        include_directories(${OPENSSL_INCLUDE_DIR})
        add_valkey_compiler_options("-DUSE_OPENSSL")
    else ()
        message(STATUS "TLS is disabled")
    endif ()
else ()
    # By default, TLS is disabled
    message(STATUS "TLS is disabled")
    set(USE_TLS 0)
endif ()

set(BUILDING_ARM64 0)
set(BUILDING_ARM32 0)

if ("${CMAKE_SYSTEM_PROCESSOR}" STREQUAL "arm64" OR "${CMAKE_SYSTEM_PROCESSOR}" STREQUAL "aarch64")
    set(BUILDING_ARM64 1)
endif ()

if ("${CMAKE_SYSTEM_PROCESSOR}" STREQUAL "arm")
    set(BUILDING_ARM32 1)
endif ()

message(STATUS "Building on ${CMAKE_HOST_SYSTEM_NAME}")
if (BUILDING_ARM64)
    message(STATUS "Compiling valkey for ARM64")
    add_valkey_linker_option("-funwind-tables")
endif ()

if (APPLE)
    add_valkey_linker_option("-Wl,-export_dynamic")
    add_valkey_linker_option("-ldl")
elseif (UNIX)
    add_valkey_linker_option("-pthread")
    add_valkey_linker_option("-ldl")
    add_valkey_linker_option("-lm")
endif ()

# Fully static programs: no dynamic loader, so they run on any Linux whose
# kernel has the syscalls used, whatever its libc. Meant for musl (musl-gcc or
# Alpine): with glibc, ld warns that a static program still needs the shared
# libraries of its glibc at runtime for getaddrinfo() and getgrnam(). TLS is
# excluded because OpenSSL is linked as shared libraries; the server also drops
# libsystemd (server/CMakeLists.txt).
if (BUILD_STATIC)
    if (USE_TLS)
        message(FATAL_ERROR "BUILD_STATIC and BUILD_TLS are mutually exclusive")
    endif ()
    add_valkey_linker_option("-static")
endif ()

# Frame pointers and debug info are kept in release builds too, so that crash
# reports and profilers produce usable stack traces.
add_valkey_compiler_options("-fno-omit-frame-pointer")
add_valkey_compiler_options("-g")
if (CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_valkey_compiler_options("-ggdb")
endif ()

# Check for Atomic
check_include_files(stdatomic.h HAVE_C11_ATOMIC)
if (HAVE_C11_ATOMIC)
    add_valkey_compiler_options("-std=gnu11")
else ()
    add_valkey_compiler_options("-std=c99")
endif ()

# Sanitizer
if (BUILD_SANITIZER)
    # Common CFLAGS
    list(APPEND VALKEY_SANITIZER_CFLAGS "-fno-sanitize-recover=all")
    list(APPEND VALKEY_SANITIZER_CFLAGS "-fno-omit-frame-pointer")
    if ("${BUILD_SANITIZER}" STREQUAL "address")
        list(APPEND VALKEY_SANITIZER_CFLAGS "-fsanitize=address")
        list(APPEND VALKEY_SANITIZER_LDFLAGS "-fsanitize=address")
    elseif ("${BUILD_SANITIZER}" STREQUAL "thread")
        list(APPEND VALKEY_SANITIZER_CFLAGS "-fsanitize=thread")
        list(APPEND VALKEY_SANITIZER_LDFLAGS "-fsanitize=thread")
    elseif ("${BUILD_SANITIZER}" STREQUAL "undefined")
        list(APPEND VALKEY_SANITIZER_CFLAGS "-fsanitize=undefined")
        list(APPEND VALKEY_SANITIZER_LDFLAGS "-fsanitize=undefined")
    else ()
        message(FATAL_ERROR "Unknown sanitizer: ${BUILD_SANITIZER}")
    endif ()
endif ()

# Common compiler flags
add_valkey_compiler_options("-pedantic")
add_valkey_compiler_options(
    "-Wall -W -Wno-missing-field-initializers -Werror=deprecated-declarations -Wstrict-prototypes -Werror=undef")

# ----------------------------------------------------
# Build options (tls et al) - end
# ----------------------------------------------------

# commands.def is generated from the command JSON files by a Python script
find_program(PYTHON_EXE python3 REQUIRED)
message(STATUS "Found python3: ${PYTHON_EXE}")

# Clear the below variables from the cache
unset(VALKEY_LDFLAGS CACHE)
unset(VALKEY_CFLAGS CACHE)
unset(HAVE_C11_ATOMIC CACHE)

