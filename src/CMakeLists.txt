project(valkey-server)

set_directory_properties(PROPERTIES CLEAN_NO_CUSTOM 1)

# Target: valkey-server
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} ${VALKEY_SERVER_CFLAGS}")
message(STATUS "CFLAGS: ${CMAKE_C_FLAGS}")

get_valkey_server_linker_option(VALKEY_SERVER_LDFLAGS)
valkey_build_and_install_bin(valkey-server "${VALKEY_SERVER_SRCS}" "${VALKEY_SERVER_LDFLAGS}" "")
add_dependencies(valkey-server generate_commands_def)
add_dependencies(valkey-server generate_fmtargs_h)
add_dependencies(valkey-server release_header)

if (DEBUG_FORCE_DEFRAG)
    message(STATUS "Forcing Active Defrag run on valkey-server")
    target_compile_definitions(valkey-server PRIVATE DEBUG_FORCE_DEFRAG)
    target_compile_definitions(valkey-server PRIVATE HAVE_DEFRAG)
endif ()

# Target: valkey-cli
list(APPEND CLI_LIBS "linenoise")
list(APPEND CLI_LIBS "valkey::valkey")
if (USE_TLS)
    list(APPEND CLI_LIBS "valkey::valkey_tls")
endif ()
valkey_build_and_install_bin(valkey-cli "${VALKEY_CLI_SRCS}" "${VALKEY_SERVER_LDFLAGS}" "${CLI_LIBS}")
add_dependencies(valkey-cli generate_commands_def)
add_dependencies(valkey-cli generate_fmtargs_h)
add_dependencies(valkey-cli release_header)

foreach (target valkey-server valkey-cli)
    if (VALKEY_RELEASE_BUILD)
        # Enable LTO for Release build
        set_property(TARGET ${target} PROPERTY INTERPROCEDURAL_OPTIMIZATION TRUE)
    endif ()
    if (BUILD_SANITIZER)
        # 'BUILD_SANITIZER' is defined in ValkeySetup module (based on user input) If defined, the variables
        # 'VALKEY_SANITIZER_CFLAGS' and 'VALKEY_SANITIZER_LDFLAGS' are set with the link & compile flags required
        target_compile_options(${target} PRIVATE ${VALKEY_SANITIZER_CFLAGS})
        target_link_options(${target} PRIVATE ${VALKEY_SANITIZER_LDFLAGS})
    endif ()
endforeach ()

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
