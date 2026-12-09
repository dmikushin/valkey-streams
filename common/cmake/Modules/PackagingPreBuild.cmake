# Run by CPack (CPACK_PRE_BUILD_SCRIPTS) on the staged install tree before it
# is archived: directories get mode 0755 whatever the mode of the build tree
# they were staged in (a setgid build directory passes its bit on to every
# directory created in it, and dpkg would create them so on the target).
file(GLOB_RECURSE staged LIST_DIRECTORIES true "${CPACK_TEMPORARY_INSTALL_DIRECTORY}/*")
foreach (path "${CPACK_TEMPORARY_INSTALL_DIRECTORY}" ${staged})
    if (IS_DIRECTORY "${path}" AND NOT IS_SYMLINK "${path}")
        file(CHMOD "${path}" PERMISSIONS OWNER_READ OWNER_WRITE OWNER_EXECUTE GROUP_READ GROUP_EXECUTE WORLD_READ
                                         WORLD_EXECUTE)
    endif ()
endforeach ()
