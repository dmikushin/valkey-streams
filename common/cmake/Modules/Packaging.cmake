# The valkey-streams package: the programs, the configuration and the systemd
# units installed by the "valkey" component (not the libvalkey development
# files), as a Debian package for the hosts the server runs on. Built on any
# host: `cpack` in a build directory, or
# `cpack --preset static` for the release build (CMakePresets.json).

set(CPACK_PACKAGE_NAME "valkey-streams")
valkey_parse_version(CPACK_PACKAGE_VERSION_MAJOR CPACK_PACKAGE_VERSION_MINOR CPACK_PACKAGE_VERSION_PATCH)
set(CPACK_PACKAGE_CONTACT "Dmitry Mikushin <dmitry@kernelgen.org>")
set(CPACK_PACKAGE_VENDOR "Dmitry Mikushin")
set(CPACK_PACKAGE_DESCRIPTION_SUMMARY "Agent mailbox server: Valkey reduced to streams, string leases and AOF")
set(CPACK_RESOURCE_FILE_LICENSE "${CMAKE_SOURCE_DIR}/COPYING")
set(CPACK_RESOURCE_FILE_README "${CMAKE_SOURCE_DIR}/README.md")
set(CPACK_STRIP_FILES TRUE)
set(CPACK_PRE_BUILD_SCRIPTS "${CMAKE_CURRENT_LIST_DIR}/PackagingPreBuild.cmake")
set(CPACK_PACKAGING_INSTALL_PREFIX "${CMAKE_INSTALL_PREFIX}")
# Debian only: a tarball cannot carry the ownership and the user, password
# and service setup the maintainer scripts do, and CPack would archive the
# files with the build user as owner.
set(CPACK_GENERATOR "DEB")

# One package holding only the runtime component "valkey" (build directory;
# project name; component; subdirectory).
set(CPACK_INSTALL_CMAKE_PROJECTS "${CMAKE_BINARY_DIR};valkey-streams;valkey;/")

# Debian
set(CPACK_DEBIAN_FILE_NAME DEB-DEFAULT)
set(CPACK_DEBIAN_PACKAGE_MAINTAINER "Dmitry Mikushin <dmitry@kernelgen.org>")
set(CPACK_DEBIAN_PACKAGE_SECTION "database")
set(CPACK_DEBIAN_PACKAGE_CONTROL_STRICT_PERMISSION TRUE)
set(deploy_debian "${CMAKE_SOURCE_DIR}/server/deploy/debian")
set(CPACK_DEBIAN_PACKAGE_CONTROL_EXTRA "${deploy_debian}/conffiles" "${deploy_debian}/postinst"
                                       "${deploy_debian}/prerm" "${deploy_debian}/postrm")
# The package is for the architecture the programs are compiled for, not the
# one dpkg reports on the build host (which may not have dpkg at all).
if (CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64|amd64)$")
    set(CPACK_DEBIAN_PACKAGE_ARCHITECTURE "amd64")
elseif (CMAKE_SYSTEM_PROCESSOR MATCHES "^(aarch64|arm64|ARM64)$")
    set(CPACK_DEBIAN_PACKAGE_ARCHITECTURE "arm64")
else ()
    set(CPACK_DEBIAN_PACKAGE_ARCHITECTURE "${CMAKE_SYSTEM_PROCESSOR}")
endif ()
# Runtime dependencies: none for the static build; otherwise the shared
# libraries the programs link, found by dpkg-shlibdeps, which only Debian-like
# build hosts have.
if (BUILD_STATIC)
    set(CPACK_DEBIAN_PACKAGE_SHLIBDEPS OFF)
else ()
    find_program(DPKG_SHLIBDEPS dpkg-shlibdeps)
    if (DPKG_SHLIBDEPS)
        set(CPACK_DEBIAN_PACKAGE_SHLIBDEPS ON)
    else ()
        message(STATUS "dpkg-shlibdeps not found: the package will not declare the shared libraries "
                       "the programs need; build it with BUILD_STATIC=ON (cmake --preset static)")
    endif ()
endif ()
# The maintainer scripts create the service user (adduser) and enable the
# units without a running systemd (deb-systemd-helper).
set(CPACK_DEBIAN_PACKAGE_DEPENDS "adduser, init-system-helpers")

include(CPack)
