# Write release.h: the git sha and dirty-line count of the tree and a build
# id, which valkey-server --version and INFO report (common/src/release.c).
# Run as a script by each build (server, client) for its own release.h:
#
#   cmake -DOUT=<generated dir>/release.h -P common/cmake/MakeReleaseHeader.cmake
#
# The file is rewritten only when the sha or the dirty count changed, so an
# unchanged tree does not recompile release.c. The build id is the host name
# and the time, or, for a reproducible build, SOURCE_DATE_EPOCH alone.
if (NOT OUT)
    message(FATAL_ERROR "usage: cmake -DOUT=<release.h> -P MakeReleaseHeader.cmake")
endif ()
get_filename_component(root "${CMAKE_CURRENT_LIST_DIR}/../.." ABSOLUTE)

set(git_sha1 "00000000")
set(git_dirty 0)
find_program(GIT_EXECUTABLE git)
if (GIT_EXECUTABLE)
    execute_process(
        COMMAND "${GIT_EXECUTABLE}" -C "${root}" show-ref --head --hash=8
        OUTPUT_VARIABLE refs
        RESULT_VARIABLE rc
        ERROR_QUIET)
    if (rc EQUAL 0 AND refs MATCHES "^([0-9a-f]+)")
        set(git_sha1 "${CMAKE_MATCH_1}")
    endif ()
    execute_process(
        COMMAND "${GIT_EXECUTABLE}" -C "${root}" diff --no-ext-diff -- common server client third_party
        OUTPUT_VARIABLE diff
        RESULT_VARIABLE rc
        ERROR_QUIET)
    if (rc EQUAL 0)
        string(REGEX MATCHALL "\n" lines "${diff}")
        list(LENGTH lines git_dirty)
    endif ()
endif ()

if (EXISTS "${OUT}")
    file(READ "${OUT}" current)
    if (current MATCHES "#define REDIS_GIT_SHA1 \"${git_sha1}\"" AND current MATCHES
                                                                    "#define REDIS_GIT_DIRTY \"${git_dirty}\"")
        return()
    endif ()
endif ()

if (DEFINED ENV{SOURCE_DATE_EPOCH})
    string(TIMESTAMP build_id "%s" UTC) # string(TIMESTAMP) reads SOURCE_DATE_EPOCH
else ()
    cmake_host_system_information(RESULT host QUERY HOSTNAME)
    string(TIMESTAMP now "%s" UTC)
    set(build_id "${host}-${now}")
endif ()
file(
    WRITE "${OUT}"
    "#define REDIS_GIT_SHA1 \"${git_sha1}\"\n"
    "#define REDIS_GIT_DIRTY \"${git_dirty}\"\n"
    "#define REDIS_BUILD_ID \"${build_id}\"\n"
    "#include \"version.h\"\n"
    "#define REDIS_BUILD_ID_RAW SERVER_NAME VALKEY_VERSION REDIS_BUILD_ID REDIS_GIT_DIRTY REDIS_GIT_SHA1\n")
