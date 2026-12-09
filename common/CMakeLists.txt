# Code compiled into both the server and the client: data structures, the event
# loop, networking helpers, the allocator wrapper, and the command table that
# both generate from commands/*.json.
#
# The two programs compile these sources with different settings (the server
# defines its allocator, e.g. USE_JEMALLOC, which changes zmalloc and its
# callers; the client uses libc malloc), so each program creates its own object
# library from them with valkey_common_library().

set(VALKEY_COMMON_SRCS
    ${CMAKE_CURRENT_LIST_DIR}/src/adlist.c
    ${CMAKE_CURRENT_LIST_DIR}/src/ae.c
    ${CMAKE_CURRENT_LIST_DIR}/src/anet.c
    ${CMAKE_CURRENT_LIST_DIR}/src/crc64.c
    ${CMAKE_CURRENT_LIST_DIR}/src/crccombine.c
    ${CMAKE_CURRENT_LIST_DIR}/src/crcspeed.c
    ${CMAKE_CURRENT_LIST_DIR}/src/hashtable.c
    ${CMAKE_CURRENT_LIST_DIR}/src/monotonic.c
    ${CMAKE_CURRENT_LIST_DIR}/src/mt19937-64.c
    ${CMAKE_CURRENT_LIST_DIR}/src/release.c
    ${CMAKE_CURRENT_LIST_DIR}/src/sds.c
    ${CMAKE_CURRENT_LIST_DIR}/src/sha256.c
    ${CMAKE_CURRENT_LIST_DIR}/src/siphash.c
    ${CMAKE_CURRENT_LIST_DIR}/src/strl.c
    ${CMAKE_CURRENT_LIST_DIR}/src/util.c
    ${CMAKE_CURRENT_LIST_DIR}/src/zmalloc.c)
set(VALKEY_COMMON_SRCS
    ${VALKEY_COMMON_SRCS}
    PARENT_SCOPE)
set(VALKEY_COMMON_INCLUDE_DIR
    ${CMAKE_CURRENT_LIST_DIR}/src
    PARENT_SCOPE)

# Generate release.h and commands.def into GENERATED_DIR, for the program being
# built in the calling directory. Defines the targets <prefix>_release_header
# and <prefix>_commands_def.
function (valkey_generate_headers prefix generated_dir)
    set(common_dir "${CMAKE_CURRENT_FUNCTION_LIST_DIR}")
    file(MAKE_DIRECTORY "${generated_dir}")

    # release.h carries the git sha and build id; it is rewritten only when they change
    add_custom_target(
        ${prefix}_release_header
        COMMAND ${CMAKE_COMMAND} "-DOUT=${generated_dir}/release.h" -P "${common_dir}/cmake/MakeReleaseHeader.cmake"
        BYPRODUCTS "${generated_dir}/release.h")

    file(GLOB command_files_json "${common_dir}/commands/*.json")
    add_custom_command(
        OUTPUT "${generated_dir}/commands.def"
        COMMAND ${PYTHON_EXE} "${common_dir}/generate-command-code.py" "${generated_dir}/commands.def"
        DEPENDS ${command_files_json} "${common_dir}/generate-command-code.py")
    add_custom_target(${prefix}_commands_def DEPENDS "${generated_dir}/commands.def")
endfunction ()

# Create the object library TARGET from the common sources, compiled with the
# flags of the calling directory. GENERATED_DIR holds that program's release.h.
function (valkey_common_library target generated_dir release_header_target)
    add_library(${target} OBJECT ${VALKEY_COMMON_SRCS})
    target_include_directories(${target} PUBLIC "${VALKEY_COMMON_INCLUDE_DIR}" "${generated_dir}")
    add_dependencies(${target} ${release_header_target})
    if (VALKEY_RELEASE_BUILD)
        set_property(TARGET ${target} PROPERTY INTERPROCEDURAL_OPTIMIZATION TRUE)
    endif ()
    if (BUILD_SANITIZER)
        target_compile_options(${target} PRIVATE ${VALKEY_SANITIZER_CFLAGS})
    endif ()
endfunction ()
