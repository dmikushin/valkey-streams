cmake_minimum_required(VERSION 3.24)

# Builds the server (server/) and the client (client/), which both compile the
# shared code in common/. Each of server/ and client/ can also be configured on
# its own: cmake -S server -B <dir>, cmake -S client -B <dir>.

set(CMAKE_MODULE_PATH ${CMAKE_MODULE_PATH} "${CMAKE_CURRENT_SOURCE_DIR}/common/cmake/Modules/")
include(ValkeyCompiler)
project("valkey")

option(BUILD_SERVER "Build the server: valkey-server, valkey-check-aof, valkey-check-rdb" ON)
option(BUILD_CLIENT "Build the client: valkey-cli and the libvalkey library" ON)

include(ValkeySetup)
add_subdirectory(common)

if (BUILD_SERVER)
    add_subdirectory(server)
endif ()
if (BUILD_CLIENT)
    add_subdirectory(client)
endif ()

# The Debian package of the server; not when another project embeds
# valkey-streams with add_subdirectory (it packages its own artefacts, and
# CPack is configured once per build tree).
if (PROJECT_IS_TOP_LEVEL)
    include(Packaging)
endif ()
