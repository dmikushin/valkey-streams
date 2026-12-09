project(valkey-server)

set_directory_properties(PROPERTIES CLEAN_NO_CUSTOM 1)

# Target: valkey-server
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} ${VALKEY_CFLAGS}")
message(STATUS "Server CFLAGS: ${CMAKE_C_FLAGS}")

get_valkey_linker_option(VALKEY_SERVER_LDFLAGS)
valkey_common_library(valkey_common_server "${VALKEY_SERVER_GENERATED_DIR}" server_release_header)
valkey_build_and_install_bin(valkey-server "${VALKEY_SERVER_SRCS}" "${VALKEY_SERVER_LDFLAGS}"
                             "${ALLOCATOR_LIB};valkey_common_server")
add_dependencies(valkey-server server_commands_def)
add_dependencies(valkey-server generate_fmtargs_h)

if (DEBUG_FORCE_DEFRAG)
    message(STATUS "Forcing Active Defrag run on valkey-server")
    target_compile_definitions(valkey-server PRIVATE DEBUG_FORCE_DEFRAG)
    target_compile_definitions(valkey-server PRIVATE HAVE_DEFRAG)
endif ()

if (VALKEY_RELEASE_BUILD)
    # Enable LTO for Release build
    set_property(TARGET valkey-server PROPERTY INTERPROCEDURAL_OPTIMIZATION TRUE)
endif ()
if (BUILD_SANITIZER)
    # 'BUILD_SANITIZER' is defined in ValkeySetup module (based on user input) If defined, the variables
    # 'VALKEY_SANITIZER_CFLAGS' and 'VALKEY_SANITIZER_LDFLAGS' are set with the link & compile flags required
    target_compile_options(valkey-server PRIVATE ${VALKEY_SANITIZER_CFLAGS})
    target_link_options(valkey-server PRIVATE ${VALKEY_SANITIZER_LDFLAGS})
endif ()

# Targets: valkey-check-aof and valkey-check-rdb are symbolic links to valkey-server, which picks its mode from the
# name it was started with
foreach (link valkey-check-rdb valkey-check-aof)
    valkey_create_symlink("valkey-server" "${link}")
    # The relative link is installed as a link
    install(
        FILES "$<TARGET_FILE_DIR:valkey-server>/${link}"
        DESTINATION ${CMAKE_INSTALL_BINDIR}
        COMPONENT "valkey")
endforeach ()

if (BUILD_UNIT_GTESTS)
    add_subdirectory(unit)
endif ()
