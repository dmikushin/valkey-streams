tags {"rdb-compression external:skip needs:debug"} {

proc dump_rdb_size {client} {
    return [file size [file join [lindex [$client config get dir] 1] dump.rdb]]
}

start_server {overrides {save "" enable-debug-command local}} {
    foreach mode {yes no} {
        test "RDB save and load round-trip with rdbcompression $mode" {
            r config set rdbcompression $mode
            r flushall
            createComplexDataset r 1000
            r set compressible [string repeat "compressible " 1000]
            set digest [debug_digest]
            assert_equal "OK" [r save]
            assert_equal "OK" [r debug reload nosave]
            assert_equal $digest [debug_digest]
        }
    }

    test {rdbcompression stores compressible strings with LZF} {
        r flushall
        r set compressible [string repeat "compressible " 1000]
        r config set rdbcompression no
        r save
        set plain_size [dump_rdb_size r]
        r config set rdbcompression yes
        r save
        assert_lessthan [dump_rdb_size r] [expr {$plain_size / 10}]
    }

    test {AOF rewrite with an LZF-compressed RDB base round-trips} {
        r config set rdbcompression yes
        r config set aof-use-rdb-preamble yes
        r config set appendonly yes
        waitForBgrewriteaof r
        r flushall
        createComplexDataset r 1000
        r set compressible [string repeat "compressible " 1000]
        set digest [debug_digest]
        r bgrewriteaof
        waitForBgrewriteaof r
        assert_equal "OK" [r debug loadaof]
        assert_equal $digest [debug_digest]
        r config set appendonly no
    }

    test {Invalid rdbcompression config is rejected} {
        assert_error {*argument must be 'yes' or 'no'*} {r config set rdbcompression lz4}
    }
}

}

tags {"rdb-compression external:skip needs:debug needs:other-server compatible-redis"} {
    start_server {start-other-server 1 config "minimal.conf" overrides {save ""}} {
        set other_server [srv 0 client]
        $other_server config set rdbcompression yes
        $other_server flushall
        createComplexDataset $other_server 1000
        set compatibility_value [string repeat "other-server-lzf " 32]
        $other_server set compatibility:key $compatibility_value
        set expected_dbsize [$other_server dbsize]
        assert_equal "OK" [$other_server save]
        set other_rdb [file join [lindex [$other_server config get dir] 1] dump.rdb]

        start_server {config "minimal.conf" overrides {save "" enable-debug-command local}} {
            test {Current server loads an LZF RDB created by another server version} {
                set current_rdb [file join [lindex [r config get dir] 1] dump.rdb]
                file copy -force $other_rdb $current_rdb
                assert_equal "OK" [r debug reload nosave]
                assert_equal $expected_dbsize [r dbsize]
                assert_equal $compatibility_value [r get compatibility:key]
            }
        }
    }
}
