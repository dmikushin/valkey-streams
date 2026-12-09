# The tests of this file aim to get coverage on all the "dismiss" methods
# that dismiss all data-types memory in the fork child. like client query
# buffer, client output buffer and replication backlog.
# Actually, we may not have many asserts in the test, since we just check for
# crashes and the dump file inconsistencies.

start_server {tags {"dismiss external:skip"}} {
    # In other tests, although we test child process dumping RDB file, but
    # memory allocations of key/values are usually small, they couldn't cover
    # the "dismiss" object methods, in this test, we create big size key/values
    # to satisfy the conditions for release memory pages, especially, we assume
    # the page size of OS is 4KB in some cases.
    test {dismiss all data types memory} {
        set bigstr [string repeat A 8192]
        set 64bytes [string repeat A 64]

        # string
        populate 100 bigstring 8192

        # stream
        r xadd bigstream * entry1 $bigstr entry2 $bigstr
        r config set stream-node-max-entries 1 ; # many small listpack nodes
        for {set i 0} {$i < 128} {incr i} {
            r xadd bigstream2 * entry $64bytes
        }
        r xgroup create bigstream2 group 0
        r xreadgroup group group consumer count 64 streams bigstream2 >

        set digest [debug_digest]
        r config set aof-use-rdb-preamble no
        r bgrewriteaof
        waitForBgrewriteaof r
        r debug loadaof
        set newdigest [debug_digest]
        assert {$digest eq $newdigest}
    }

    test {dismiss client output buffer} {
        # Big output buffer
        set item [string repeat "x" 100000]
        for {set i 0} {$i < 100} {incr i} {
            r xadd mylist * f $item
        }
        set rd [valkey_deferring_client]
        $rd xrange mylist - +
        $rd flush
        after 100

        r bgsave
        waitForBgsave r
        assert_equal $item [lindex [r xrange mylist - + count 1] 0 1 1]
    }

    test {dismiss client query buffer} {
        # Big pending query buffer
        set bigstr [string repeat A 8192]
        set rd [valkey_deferring_client]
        $rd write "*2\r\n\$8192\r\n"
        $rd write $bigstr\r\n
        $rd flush
        after 100

        r bgsave
        waitForBgsave r
    }
}
