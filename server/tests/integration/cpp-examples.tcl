# The C++ examples of client/examples/cpp, run against a server: each checks
# what it demonstrates and exits non-zero if anything is not as it says.
# Built only with BUILD_CLIENT_CXX (not by the static preset); skipped when
# the binaries are not in VALKEY_BIN_DIR.

set examples {01-hello 02-stream 03-consumer-group 04-long-poll 05-lease 06-idempotent-send 07-redelivery 08-agent}

start_server {tags {"cpp-examples external:skip"} overrides {appendonly yes appendfsync always}} {
    # Examples 06 and 08 lease addresses of the node "example" through its router.
    r select 0
    set example_log [tmpfile router-example.log]
    set example_router [exec [file join $::VALKEY_BIN_DIR valkey-router] --id example --host [srv 0 host] --port [srv 0 port] --block 100 2>> $example_log &]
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
                    fail "$example (run $round) failed:\n$out\nrouter log:\n[exec cat $example_log]"
                }
                assert_match "*done" [string trim $out]
            }
        }
    }

    # Gone before the router of "self" starts: a router shutting down still
    # reads lease-req, and would dead-letter the self-test's lease requests.
    catch {exec kill $example_router}
    wait_for_condition 100 50 {
        [catch {exec ps -o stat= -p $example_router} st] || [string match Z* $st]
    } else {
        fail "router example did not exit"
    }

    test "C++ interface self-test" {
        set bin [file join $::VALKEY_BIN_DIR vstreams-selftest]
        if {![file executable $bin]} {
            skip "$bin not built (BUILD_CLIENT_CXX=OFF)"
        }
        # agent-mail controls are decided by the router of the node "self"
        r select 0
        set log [tmpfile router-self.log]
        set router [exec [file join $::VALKEY_BIN_DIR valkey-router] --id self --host [srv 0 host] --port [srv 0 port] --block 100 2>> $log &]
        # The build copies the shared gateway contract beside the self-test;
        # do not derive a source path from the test runner's working directory.
        set vectors [file join $::VALKEY_BIN_DIR agent-mail-v2.json]
        assert {[file isfile $vectors]}
        set failed [catch {exec $bin -h [srv 0 host] -p [srv 0 port] -v $vectors 2>@1} out]
        catch {exec kill $router}
        if {$failed} {
            fail "vstreams-selftest failed:\n$out\nrouter log:\n[exec cat $log]"
        }
        # print the checks so that a log shows each one
        puts $out
        assert_match "*done" [string trim $out]
    }
}
