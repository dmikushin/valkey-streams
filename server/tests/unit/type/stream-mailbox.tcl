start_server {
    tags {"stream"}
} {
    test {Mailbox long-poll: blocked XREADGROUP receives exactly the entry XADDed by another client} {
        r DEL mbox
        r XGROUP CREATE mbox g $ MKSTREAM

        set rd [valkey_deferring_client]
        $rd XREADGROUP GROUP g c1 BLOCK 0 STREAMS mbox ">"
        wait_for_blocked_clients_count 1

        set id [r XADD mbox * f v]
        set res [$rd read]

        assert_equal mbox [lindex $res 0 0]
        assert_equal 1 [llength [lindex $res 0 1]]
        assert_equal [list $id {f v}] [lindex $res 0 1 0]

        $rd close
        wait_for_blocked_clients_count 0
    }

    test {Mailbox fan-out: both consumer groups receive the same entry} {
        r DEL mbox
        r XGROUP CREATE mbox g1 $ MKSTREAM
        r XGROUP CREATE mbox g2 $ MKSTREAM

        set id [r XADD mbox * f v]

        set r1 [r XREADGROUP GROUP g1 c1 STREAMS mbox ">"]
        set r2 [r XREADGROUP GROUP g2 c1 STREAMS mbox ">"]

        assert_equal [list $id {f v}] [lindex $r1 0 1 0]
        assert_equal [list $id {f v}] [lindex $r2 0 1 0]
        # A single entry serves both groups: it is not duplicated in the stream.
        assert_equal 1 [r XLEN mbox]
    }

    test {Mailbox redelivery: unacked entry is pending, XAUTOCLAIM hands it to c2, XACK clears it} {
        r DEL mbox
        r XGROUP CREATE mbox g $ MKSTREAM
        set id [r XADD mbox * f v]

        r XREADGROUP GROUP g c1 STREAMS mbox ">"
        # XPENDING without a range returns a summary, whose first field is the count.
        assert_equal 1 [lindex [r XPENDING mbox g] 0]

        set pending [r XPENDING mbox g - + 10]
        assert_equal $id [lindex $pending 0 0]
        assert_equal c1 [lindex $pending 0 1]

        # min-idle 0: the entry is claimable immediately by another consumer.
        set res [r XAUTOCLAIM mbox g c2 0 - COUNT 10]
        assert_equal $id [lindex $res 1 0 0]

        set pending [r XPENDING mbox g - + 10]
        assert_equal c2 [lindex $pending 0 1]

        assert_equal 1 [r XACK mbox g $id]
        assert_equal 0 [lindex [r XPENDING mbox g] 0]
    }

    test {Mailbox lease: SET NX PX is exclusive, DELIFEQ releases only the owner, PX expires} {
        r DEL lease

        assert_equal OK [r SET lease owner1 NX PX 100000]
        # A second owner cannot take a live lease.
        assert_equal {} [r SET lease owner2 NX PX 100000]
        assert_equal owner1 [r GET lease]

        # Releasing with the wrong owner token is a no-op.
        assert_equal 0 [r DELIFEQ lease owner2]
        assert_equal 1 [r EXISTS lease]
        assert_equal owner1 [r GET lease]

        # Releasing with the right token deletes the key.
        assert_equal 1 [r DELIFEQ lease owner1]
        assert_equal 0 [r EXISTS lease]

        assert_equal OK [r SET lease x NX PX 50]
        after 100
        wait_for_condition 50 100 {
            [r EXISTS lease] == 0
        } else {
            fail "lease did not expire after its PX TTL"
        }
    }

    test {Mailbox batch release: DELIFEQ inside MULTI/EXEC returns one result per key} {
        r DEL k1 k2 k3
        r SET k1 a
        r SET k2 b
        r SET k3 a

        r MULTI
        r DELIFEQ k1 a
        r DELIFEQ k2 wrong
        r DELIFEQ k3 a
        assert_equal {1 0 1} [r EXEC]

        assert_equal 0 [r EXISTS k1]
        assert_equal 1 [r EXISTS k2]
        assert_equal b [r GET k2]
        assert_equal 0 [r EXISTS k3]
    }

    test {Mailbox idempotent send: WATCH+GET on the dedup key lets the producer skip a duplicate XADD} {
        r DEL mbox dedup:42

        r WATCH dedup:42
        assert_equal {} [r GET dedup:42]
        r MULTI
        r SET dedup:42 1 NX PX 60000
        r XADD mbox * f v
        set res [r EXEC]
        assert_equal OK [lindex $res 0]
        assert_equal 1 [r XLEN mbox]

        # The producer retries: the dedup key is already there, so it never
        # queues the XADD and the stream does not grow.
        r WATCH dedup:42
        assert_equal 1 [r GET dedup:42]
        r UNWATCH
        assert_equal 1 [r XLEN mbox]
    }

    test {Mailbox idempotent send: a concurrent dedup write aborts the producer's EXEC} {
        r DEL mbox dedup:43

        set rA [valkey_client]
        $rA WATCH dedup:43
        assert_equal {} [$rA GET dedup:43]

        # Another producer wins the race before the watched transaction runs.
        r SET dedup:43 1

        $rA MULTI
        $rA SET dedup:43 1 NX PX 60000
        $rA XADD mbox * f v
        assert_equal {} [$rA EXEC]
        $rA close

        # The aborted transaction must not have appended to the stream.
        assert_equal 0 [r XLEN mbox]
    }

    test {Mailbox retention: XTRIM MINID and MAXLEN drop the oldest entries} {
        r DEL mbox
        foreach id {1-0 2-0 3-0 4-0 5-0} {
            r XADD mbox $id f v
        }
        assert_equal 5 [r XLEN mbox]

        assert_equal 2 [r XTRIM mbox MINID 3]
        assert_equal 3 [r XLEN mbox]
        set ids {}
        foreach e [r XRANGE mbox - +] {
            lappend ids [lindex $e 0]
        }
        assert_equal {3-0 4-0 5-0} $ids

        assert_equal 2 [r XTRIM mbox MAXLEN 1]
        assert_equal 1 [r XLEN mbox]
        set ids {}
        foreach e [r XRANGE mbox - +] {
            lappend ids [lindex $e 0]
        }
        assert_equal {5-0} $ids
    }
}

start_server {tags {"stream external:skip"} overrides {appendonly yes appendfsync always auto-aof-rewrite-percentage 0}} {
    test {Mailbox durability: stream, group PEL and lease TTL survive a restart and an AOF rewrite} {
        r DEL mbox lease
        r XGROUP CREATE mbox g $ MKSTREAM
        r XADD mbox * f v1
        r XADD mbox * f v2
        # Read one entry without acking: it becomes part of the group PEL.
        r XREADGROUP GROUP g c1 COUNT 1 STREAMS mbox ">"
        assert_equal 1 [lindex [r XPENDING mbox g] 0]
        assert_equal OK [r SET lease owner1 PX 100000]
        set read_id [lindex [r XPENDING mbox g - + 10] 0 0]

        # Phase 1: plain restart, the AOF is replayed from the append log.
        restart_server 0 true false
        assert_equal 2 [r XLEN mbox]
        set pending [r XPENDING mbox g - + 10]
        assert_equal 1 [llength $pending]
        assert_equal $read_id [lindex $pending 0 0]
        assert_equal c1 [lindex $pending 0 1]
        assert_equal owner1 [r GET lease]
        assert_range [r PTTL lease] 1 100000

        # Phase 2: rewrite the AOF (an RDB-preamble base file, the default) and
        # restart again, so the rewritten file is what the server loads.
        r BGREWRITEAOF
        waitForBgrewriteaof r
        restart_server 0 true false
        assert_equal 2 [r XLEN mbox]
        set pending [r XPENDING mbox g - + 10]
        assert_equal 1 [llength $pending]
        assert_equal $read_id [lindex $pending 0 0]
        assert_equal c1 [lindex $pending 0 1]
        assert_equal owner1 [r GET lease]
        assert_range [r PTTL lease] 1 100000
    }
}
