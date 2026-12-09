project(linenoise)

set(SRCS "${CMAKE_CURRENT_LIST_DIR}/linenoise.c" "${CMAKE_CURRENT_LIST_DIR}/linenoise.h")
add_library(linenoise STATIC ${SRCS})
# linenoise is not performance critical: optimize it for size, as its upstream Makefile does
target_compile_options(linenoise PRIVATE -Os)
