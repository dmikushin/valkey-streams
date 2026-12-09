# Toolchain for the fully static build against musl (BUILD_STATIC=ON, the
# "static" preset): musl-gcc, the musl wrapper of the host gcc, when it is
# installed (e.g. the musl package on Arch or musl-tools on Debian); otherwise
# the native compiler, which must then belong to a musl system such as Alpine.
find_program(VALKEY_MUSL_GCC musl-gcc)
if (VALKEY_MUSL_GCC)
    set(CMAKE_C_COMPILER "${VALKEY_MUSL_GCC}")
else ()
    find_program(VALKEY_NATIVE_CC NAMES cc gcc REQUIRED)
    execute_process(
        COMMAND "${VALKEY_NATIVE_CC}" -dumpmachine
        OUTPUT_VARIABLE VALKEY_NATIVE_TARGET
        OUTPUT_STRIP_TRAILING_WHITESPACE)
    if (NOT VALKEY_NATIVE_TARGET MATCHES "musl")
        message(FATAL_ERROR "The static build needs musl: install musl-gcc, or build on a musl system "
                            "such as Alpine (the compiler here targets ${VALKEY_NATIVE_TARGET})")
    endif ()
    set(CMAKE_C_COMPILER "${VALKEY_NATIVE_CC}")
endif ()
