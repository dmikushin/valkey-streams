# The C++ examples of client/examples/cpp, run against a server: each checks
# what it demonstrates and exits non-zero if anything is not as it says.
# Built only with BUILD_CLIENT_CXX (not by the static preset); skipped when
# the binaries are not in VALKEY_BIN_DIR.

set examples {01-hello 02-stream 03-consumer-group 04-long-poll 05-lease 06-idempotent-send 07-redelivery 08-agent}

start_server {tags {"cpp-examples external:skip"} overrides {appendonly yes appendfsync always}} {
    foreach example $examples {
        set bin [file join $::VALKEY_BIN_DIR vstreams-example-$example]
        test "C++ example $example" {
            if {![file executable $bin]} {
                skip "$bin not built (BUILD_CLIENT_CXX=OFF)"
            }
            # Twice: a second run must not trip over what the first left
            # (idempotency keys live an hour).
            foreach round {1 2} {
                if {[catch {exec $bin -h [srv 0 host] -p [srv 0 port] 2>@1} out]} {
                    fail "$example (run $round) failed:\n$out"
                }
                assert_match "*done" [string trim $out]
            }
        }
    }

    test "C++ interface self-test" {
        set bin [file join $::VALKEY_BIN_DIR vstreams-selftest]
        if {![file executable $bin]} {
            skip "$bin not built (BUILD_CLIENT_CXX=OFF)"
        }
        if {[catch {exec $bin -h [srv 0 host] -p [srv 0 port] 2>@1} out]} {
            fail "vstreams-selftest failed:\n$out"
        }
        assert_match "*done" [string trim $out]
    }
}
