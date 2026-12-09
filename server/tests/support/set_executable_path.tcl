# Directory holding the binaries under test. The suite runs from server/; by
# default it tests ../build/bin, where the top-level
# `cmake -B build && cmake --build build` puts them. Set VALKEY_BIN_DIR to use
# another build directory (absolute, or relative to server/). The tests run
# valkey-cli as a tool and integration/router.tcl runs valkey-router, so both
# must be in the same directory as valkey-server.
if {[info exists ::env(VALKEY_BIN_DIR)]} {
    set ::VALKEY_BIN_DIR [file normalize $::env(VALKEY_BIN_DIR)]
} else {
    set ::VALKEY_BIN_DIR [file normalize "[pwd]/../build/bin"]
}

set ::VALKEY_SERVER_BIN    [file join $::VALKEY_BIN_DIR valkey-server]
set ::VALKEY_CLI_BIN       [file join $::VALKEY_BIN_DIR valkey-cli]
set ::VALKEY_ROUTER_BIN    [file join $::VALKEY_BIN_DIR valkey-router]
set ::VALKEY_CHECK_AOF_BIN [file join $::VALKEY_BIN_DIR valkey-check-aof]
set ::VALKEY_CHECK_RDB_BIN [file join $::VALKEY_BIN_DIR valkey-check-rdb]

if {![file executable $::VALKEY_SERVER_BIN]} {
    error "Binary not found or not executable: $::VALKEY_SERVER_BIN"
}
