source tests/support/aofmanifest.tcl
set defaults { appendonly {yes} appendfilename {appendonly.aof} appenddirname {appendonlydir} aof-use-rdb-preamble {no} }
set server_path [tmpdir server.aof]

tags {"aof external:skip"} {
    # Specific test for a regression where internal buffers were not properly
    # cleaned after a child responsible for an AOF rewrite exited. This buffer
    # was subsequently appended to the new AOF, resulting in duplicate commands.
    start_server_aof [list dir $server_path] {
        set client [valkey [srv host] [srv port] 0 $::tls]

        # Write load: 20000 XADDs streamed over one connection by valkey-cli --pipe.
        set cmds [tmpfile "aof_race_cmds"]
        set cmds_fd [open $cmds "w"]
        for {set i 0} {$i < 20000} {incr i} {
            puts -nonewline $cmds_fd [formatCommand xadd foo * f v]
        }
        close $cmds_fd
        set load [open "|$::VALKEY_CLI_BIN -s [srv unixsocket] --pipe < $cmds" "r"]

        wait_for_condition 100 1 {
            [$client xlen foo] > 0
        } else {
            # Don't care if it fails.
        }

        # The load should be running by now: start background rewrite
        $client bgrewriteaof

        # Read until the load pipe reaches EOF
        while {[string length [read $load]] > 0} {}
        close $load
        file delete $cmds

        waitForBgrewriteaof $client

        # Check contents of foo
        assert_equal 20000 [$client xlen foo]
    }

    # Restart server to replay AOF
    start_server_aof [list dir $server_path] {
        set client [valkey [srv host] [srv port] 0 $::tls]
        wait_done_loading $client
        assert_equal 20000 [$client xlen foo]
    }
}
