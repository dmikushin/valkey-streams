project(jemalloc)

# Build jemalloc using configure && make install, out of the source tree: the
# objects and the generated headers go to the build directory, so build
# directories with different compilers or libcs (e.g. a musl static build next
# to a glibc one) and concurrent configures never share jemalloc's state.
set(JEMALLOC_INSTALL_DIR ${CMAKE_BINARY_DIR}/jemalloc-build)
set(JEMALLOC_OBJ_DIR ${CMAKE_BINARY_DIR}/jemalloc-obj)
set(JEMALLOC_SRC_DIR ${CMAKE_CURRENT_LIST_DIR})
if (NOT EXISTS ${JEMALLOC_INSTALL_DIR}/lib/libjemalloc.a)
    message(STATUS "Building jemalloc (custom build)")
    message(STATUS "JEMALLOC_SRC_DIR = ${JEMALLOC_SRC_DIR}")
    message(STATUS "JEMALLOC_INSTALL_DIR = ${JEMALLOC_INSTALL_DIR}")

    # configure must probe the compiler valkey-server is built with, or
    # jemalloc's configuration disagrees with the libc being linked: probed
    # with a glibc gcc it sets JEMALLOC_STRERROR_R_RETURNS_CHAR_WITH_GNU_SOURCE,
    # and that code then dereferences musl's int-returning strerror_r().
    file(MAKE_DIRECTORY ${JEMALLOC_OBJ_DIR})
    execute_process(
        COMMAND ${CMAKE_COMMAND} -E env "CC=${CMAKE_C_COMPILER}" sh -c "${JEMALLOC_SRC_DIR}/configure --disable-cxx \
            --with-version=5.3.0-0-g0 --with-lg-quantum=3 --disable-cache-oblivious --with-jemalloc-prefix=je_ \
            --enable-static --disable-shared --prefix=${JEMALLOC_INSTALL_DIR}"
        WORKING_DIRECTORY ${JEMALLOC_OBJ_DIR} RESULTS_VARIABLE CONFIGURE_RESULT)

    if (NOT ${CONFIGURE_RESULT} EQUAL 0)
        message(FATAL_ERROR "Jemalloc configure failed")
    endif ()

    execute_process(COMMAND make -j${VALKEY_PROCESSOR_COUNT} lib/libjemalloc.a install
                    WORKING_DIRECTORY "${JEMALLOC_OBJ_DIR}" RESULTS_VARIABLE MAKE_RESULT)

    if (NOT ${MAKE_RESULT} EQUAL 0)
        message(FATAL_ERROR "Jemalloc build failed")
    endif ()
endif ()

# Import the compiled library as a CMake target
add_library(jemalloc STATIC IMPORTED GLOBAL)
set_target_properties(jemalloc PROPERTIES IMPORTED_LOCATION "${JEMALLOC_INSTALL_DIR}/lib/libjemalloc.a"
                                          INCLUDE_DIRECTORIES "${JEMALLOC_INSTALL_DIR}/include")
