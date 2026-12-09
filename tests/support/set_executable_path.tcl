# Directory holding the binaries under test. By default it is build/bin, where
# `cmake -B build && cmake --build build` puts them; set VALKEY_BIN_DIR to use
# another CMake build directory (absolute, or relative to the repository root).
if {[info exists ::env(VALKEY_BIN_DIR)]} {
    set ::VALKEY_BIN_DIR [file normalize $::env(VALKEY_BIN_DIR)]
} else {
    set ::VALKEY_BIN_DIR "[pwd]/build/bin"
}

set ::VALKEY_SERVER_BIN    [file join $::VALKEY_BIN_DIR valkey-server]
set ::VALKEY_CLI_BIN       [file join $::VALKEY_BIN_DIR valkey-cli]
set ::VALKEY_CHECK_AOF_BIN [file join $::VALKEY_BIN_DIR valkey-check-aof]
set ::VALKEY_CHECK_RDB_BIN [file join $::VALKEY_BIN_DIR valkey-check-rdb]

if {![file executable $::VALKEY_SERVER_BIN]} {
    error "Binary not found or not executable: $::VALKEY_SERVER_BIN"
}
