# Return the current host distro name. For example: ubuntu, debian, amzn etc
function (valkey_get_distro_name DISTRO_NAME)
    if (LINUX AND NOT APPLE)
        execute_process(
            COMMAND /bin/bash "-c" "cat /etc/os-release |grep ^ID=|cut -d = -f 2"
            OUTPUT_VARIABLE _OUT_VAR
            OUTPUT_STRIP_TRAILING_WHITESPACE)
        # clean the output
        string(REPLACE "\"" "" _OUT_VAR "${_OUT_VAR}")
        string(REPLACE "." "" _OUT_VAR "${_OUT_VAR}")
        set(${DISTRO_NAME}
            "${_OUT_VAR}"
            PARENT_SCOPE)
    elseif (APPLE)
        set(${DISTRO_NAME}
            "darwin"
            PARENT_SCOPE)
    elseif (IS_FREEBSD)
        set(${DISTRO_NAME}
            "freebsd"
            PARENT_SCOPE)
    else ()
        set(${DISTRO_NAME}
            "unknown"
            PARENT_SCOPE)
    endif ()
endfunction ()

function (valkey_parse_version OUT_MAJOR OUT_MINOR OUT_PATCH)
    # Read and parse package version from version.h file
    file(STRINGS ${CMAKE_CURRENT_FUNCTION_LIST_DIR}/../../src/version.h VERSION_LINES)
    foreach (LINE ${VERSION_LINES})
        string(FIND "${LINE}" "#define VALKEY_VERSION " VERSION_STR_POS)
        if (VERSION_STR_POS GREATER -1)
            string(REPLACE "#define VALKEY_VERSION " "" LINE "${LINE}")
            string(REPLACE "\"" "" LINE "${LINE}")
            # Change "." to ";" to make it a list
            string(REPLACE "." ";" LINE "${LINE}")
            list(GET LINE 0 _MAJOR)
            list(GET LINE 1 _MINOR)
            list(GET LINE 2 _PATCH)
            message(STATUS "Valkey version: ${_MAJOR}.${_MINOR}.${_PATCH}")
            # Set the output variables
            set(${OUT_MAJOR}
                ${_MAJOR}
                PARENT_SCOPE)
            set(${OUT_MINOR}
                ${_MINOR}
                PARENT_SCOPE)
            set(${OUT_PATCH}
                ${_PATCH}
                PARENT_SCOPE)
        endif ()
    endforeach ()
endfunction ()

# Parse a yes/no build option value into OUT_ARG_ENUM: `yes` | `1` | `on` => 1, `no` | `0` | `off` => 0. Any other value
# is a configuration error.
function (valkey_parse_build_option OPTION_VALUE OUT_ARG_ENUM)
    string(TOLOWER "${OPTION_VALUE}" OPTION_VALUE)
    if ("${OPTION_VALUE}" MATCHES "^(yes|1|on)$")
        set(${OUT_ARG_ENUM}
            1
            PARENT_SCOPE)
    elseif ("${OPTION_VALUE}" MATCHES "^(no|0|off)$")
        set(${OUT_ARG_ENUM}
            0
            PARENT_SCOPE)
    else ()
        message(FATAL_ERROR "Invalid build option value '${OPTION_VALUE}', expected one of: yes, no, on, off, 1, 0")
    endif ()
endfunction ()

function (valkey_pkg_config PKGNAME OUT_VARIABLE)
    if (NOT FOUND_PKGCONFIG)
        # Locate pkg-config once
        find_package(PkgConfig REQUIRED)
        set(FOUND_PKGCONFIG 1)
    endif ()
    pkg_check_modules(__PREFIX REQUIRED ${PKGNAME})
    message(STATUS "Found library for '${PKGNAME}': ${__PREFIX_LIBRARIES}")
    set(${OUT_VARIABLE}
        "${__PREFIX_LIBRARIES}"
        PARENT_SCOPE)
endfunction ()
