# Deployment of the server as a systemd service: configuration, units and the
# helper they run. Installed with the binaries (component "valkey") and
# packaged by CPack (common/cmake/Modules/Packaging.cmake); the Debian
# maintainer scripts in debian/ create the user and the password and start
# the service.
#
# The units and valkey-streams-ctl name the programs by absolute path, so they
# are generated from the install prefix and cannot diverge from where the
# binaries go. The configuration and the units live at the fixed system paths
# the service expects (/etc/valkey-streams, the systemd unit directory).

set(VALKEY_DEPLOY_BINDIR "${CMAKE_INSTALL_FULL_BINDIR}")
set(VALKEY_DEPLOY_CONFDIR "/etc/valkey-streams")
set(VALKEY_DEPLOY_UNITDIR
    "/lib/systemd/system"
    CACHE PATH "Directory the systemd units are installed into")

foreach (unit valkey-streams.service valkey-streams-aofrw.service)
    configure_file("${CMAKE_CURRENT_SOURCE_DIR}/${unit}.in" "${CMAKE_CURRENT_BINARY_DIR}/${unit}" @ONLY)
endforeach ()
configure_file("${CMAKE_CURRENT_SOURCE_DIR}/valkey-streams-ctl.in" "${CMAKE_CURRENT_BINARY_DIR}/valkey-streams-ctl" @ONLY)

install(
    PROGRAMS "${CMAKE_CURRENT_BINARY_DIR}/valkey-streams-ctl"
    DESTINATION ${CMAKE_INSTALL_BINDIR}
    COMPONENT "valkey")
install(
    FILES "${CMAKE_CURRENT_SOURCE_DIR}/valkey-streams.conf"
    DESTINATION "${VALKEY_DEPLOY_CONFDIR}"
    PERMISSIONS OWNER_READ OWNER_WRITE GROUP_READ
    COMPONENT "valkey")
install(
    FILES "${CMAKE_CURRENT_BINARY_DIR}/valkey-streams.service" "${CMAKE_CURRENT_BINARY_DIR}/valkey-streams-aofrw.service"
          "${CMAKE_CURRENT_SOURCE_DIR}/valkey-streams-aofrw.timer"
    DESTINATION "${VALKEY_DEPLOY_UNITDIR}"
    COMPONENT "valkey")
