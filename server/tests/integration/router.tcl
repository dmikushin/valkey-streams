# Hierarchical routing (design-docs/hierarchical-routing.md): a downstream
# server D whose valkey-router forwards to an upstream server U, which is a
# root. Subscribers: alice on D, bob on U.

proc router_start {id level {upstream_level ""}} {
    set log [tmpfile "router-$id.log"]
    set args [list --id $id --host [srv $level host] --port [srv $level port] --block 100 --lock-ttl 2000]
    if {$upstream_level ne ""} {
        lappend args --upstream-host [srv $upstream_level host] --upstream-port [srv $upstream_level port]
    }
    set pid [exec $::VALKEY_ROUTER_BIN {*}$args 2>> $log &]
    return [list $pid $log]
}

proc router_stop {router {sig TERM}} {
    set pid [lindex $router 0]
    catch {exec kill -$sig $pid}
    wait_for_condition 100 50 {
        [catch {exec ps -o stat= -p $pid} st] || [string match Z* $st]
    } else {
        fail "router $pid did not exit"
    }
}

# The client send protocol of the design: idempotency key, local mailbox or
# the outbox, wake entry for an unleased local address, all in one EXEC.
proc mailbox_send {level mid to body} {
    while 1 {
        r $level watch dedup:$mid sub:$to lease:$to
        if {[r $level get dedup:$mid] ne {}} {
            r $level unwatch
            return dup
        }
        set local [r $level exists sub:$to]
        set leased [r $level exists lease:$to]
        r $level multi
        r $level set dedup:$mid 1 nx px 600000
        if {$local} {
            r $level xadd mbox:$to * mid $mid to $to from test body $body
            if {!$leased} { r $level xadd wake * addr $to }
        } else {
            r $level xadd outbox * mid $mid to $to from test body $body
        }
        if {[r $level exec] ne {}} { return sent }
    }
}

# Stream lengths and pending counts on both servers, for failure messages.
proc router_state {} {
    set out {}
    foreach level {0 -1} {
        foreach stream {outbox inbox dead} {
            lappend out "$level:$stream=[r $level xlen $stream]"
        }
        lappend out "$level:dedup:c1=[r $level exists dedup:c1]"
    }
    return [join $out " "]
}

# Number of entries of a stream whose mid is in the list of mids.
proc count_mids {level stream mids} {
    set n 0
    foreach entry [r $level xrange $stream - +] {
        if {[lsearch -exact $mids [dict get [lindex $entry 1] mid]] >= 0} { incr n }
    }
    return $n
}

proc field_of {level stream mid field} {
    foreach entry [r $level xrange $stream - +] {
        set f [lindex $entry 1]
        if {[dict get $f mid] eq $mid} { return [dict get $f $field] }
    }
    return {}
}

set aof_overrides {appendonly yes appendfsync always}

start_server [list tags {"router external:skip"} overrides $aof_overrides] {
start_server [list overrides $aof_overrides] {
    # The routers work in database 0; the test clients start in database 9.
    r select 0
    r -1 select 0
    r -1 set sub:bob 1
    r set sub:alice 1
    set ru [router_start U -1]
    set rd [router_start D 0 -1]

    test {Router: a message for a local subscriber stays local} {
        assert_equal sent [mailbox_send 0 l1 alice hello]
        assert_equal 1 [count_mids 0 mbox:alice l1]
        assert_equal 1 [r xlen wake]
        after 300
        assert_equal 0 [r xlen outbox]
        assert_equal 0 [r -1 xlen inbox]
        assert_equal 0 [r -1 exists mbox:alice]
    }

    test {Router: a message for a remote subscriber reaches the upstream exactly once} {
        assert_equal sent [mailbox_send 0 r1 bob hi]
        assert_equal dup [mailbox_send 0 r1 bob hi]
        # A second copy in the outbox, as left by a router that crashed between
        # the upstream's EXEC and its own XACK: the upstream's dedup key stops it.
        r xadd outbox * mid r1 to bob from test body hi
        wait_for_condition 50 100 {
            [count_mids -1 mbox:bob r1] == 1 && [r xlen outbox] == 0
        } else {
            fail "r1 not forwarded"
        }
        after 300
        assert_equal 1 [count_mids -1 mbox:bob r1]
        assert_equal D [field_of -1 mbox:bob r1 path]
        assert_equal 1 [field_of -1 mbox:bob r1 hops]
        assert_equal 0 [lindex [r xpending outbox router] 0]
        assert_equal 0 [r -1 xlen inbox]
        assert_equal 0 [lindex [r -1 xpending inbox router] 0]
    }

    test {Router: the downstream acknowledges on acceptance and keeps custody while the upstream is down} {
        catch {r -1 shutdown}
        set mids {}
        for {set i 0} {$i < 50} {incr i} {
            lappend mids a$i
            assert_equal sent [mailbox_send 0 a$i bob m$i]
        }
        # Stay down longer than the 2 s router-lock lease, so that U comes back
        # from its AOF with the lock already expired and U's router has to
        # take it again before it routes.
        after 2500
        assert_equal 50 [r xlen outbox]
        restart_server -1 true false
        r -1 select 0
        wait_for_condition 100 100 {
            [count_mids -1 mbox:bob $mids] == 50 && [r xlen outbox] == 0
        } else {
            fail "backlog not delivered after the upstream came back"
        }
        after 300
        assert_equal 50 [count_mids -1 mbox:bob $mids]
        foreach mid $mids { assert_equal 1 [count_mids -1 mbox:bob $mid] }
        assert_equal 0 [lindex [r xpending outbox router] 0]
    }

    test {Router: a restarted router resumes the entries pending from its predecessor} {
        router_stop $rd KILL
        set mids {}
        for {set i 0} {$i < 10} {incr i} {
            lappend mids p$i
            mailbox_send 0 p$i bob x
        }
        # The killed router had read them (they are in its PEL) but not forwarded.
        r xreadgroup group router router count 10 streams outbox >
        assert_equal 10 [lindex [r xpending outbox router] 0]
        set rd [router_start D 0 -1]
        wait_for_condition 100 100 {
            [count_mids -1 mbox:bob $mids] == 10 && [r xlen outbox] == 0
        } else {
            fail "pending entries not resumed"
        }
        assert_equal 0 [lindex [r xpending outbox router] 0]
    }

    test {Router: only one router runs per server} {
        set second [router_start D 0 -1]
        wait_for_condition 50 100 {
            [string match "*another router holds router-lock*" [exec cat [lindex $second 1]]]
        } else {
            fail "second router did not wait for the lock"
        }
        router_stop $second
    }

    test {Router: a root dead-letters a message for an unknown address} {
        mailbox_send 0 n1 nobody x
        wait_for_condition 50 100 {
            [count_mids -1 dead n1] == 1
        } else {
            fail "n1 not dead-lettered at the root"
        }
        assert_equal noroute [field_of -1 dead n1 reason]
        assert_equal U [field_of -1 dead n1 at]
        assert_equal 0 [r xlen outbox]
        assert_equal 0 [r -1 xlen outbox]
    }

    test {Router: a target key of the wrong type dead-letters the message instead of losing it} {
        r -1 set sub:wt 1
        r -1 set mbox:wt not-a-stream
        mailbox_send 0 w1 wt x
        wait_for_condition 50 100 {
            [count_mids -1 dead w1] == 1
        } else {
            fail "w1 not dead-lettered: [router_state]"
        }
        assert_equal wrongtype [field_of -1 dead w1 reason]
        assert_equal 0 [r -1 xlen inbox]
        assert_equal 0 [lindex [r -1 xpending inbox router] 0]
        assert_equal not-a-stream [r -1 get mbox:wt]
    }

    test {Router: message bodies are forwarded byte for byte} {
        set body "a\x00b\r\n\xffz"
        mailbox_send 0 b1 bob $body
        wait_for_condition 50 100 {
            [count_mids -1 mbox:bob b1] == 1
        } else {
            fail "b1 not forwarded"
        }
        assert_equal $body [field_of -1 mbox:bob b1 body]
    }

    test {Router: a stalled router whose lock was taken over stops routing} {
        set stalled [lindex $rd 0]
        exec kill -STOP $stalled
        # Let its 2 s lease lapse, then start its successor.
        after 2500
        set rd [router_start D 0 -1]
        set mids {}
        for {set i 0} {$i < 10} {incr i} {
            lappend mids s$i
            mailbox_send 0 s$i bob x
        }
        exec kill -CONT $stalled
        wait_for_condition 50 100 {
            [catch {exec ps -o stat= -p $stalled} st] || [string match Z* $st]
        } else {
            fail "the stalled router kept running after losing router-lock"
        }
        wait_for_condition 100 100 {
            [count_mids -1 mbox:bob $mids] == 10 && [r xlen outbox] == 0
        } else {
            fail "messages not delivered by the successor"
        }
        foreach mid $mids { assert_equal 1 [count_mids -1 mbox:bob $mid] }
    }

    test {Router: a forwarding loop is refused} {
        # Misconfigure U to forward to D: D -> U -> D is a cycle.
        router_stop $ru
        set ru [router_start U -1 0]
        mailbox_send 0 c1 carol x
        wait_for_condition 50 100 {
            [count_mids 0 dead c1] == 1
        } else {
            fail "loop not detected: [router_state]"
        }
        assert_equal loop [field_of 0 dead c1 reason]
        assert_equal D [field_of 0 dead c1 at]
        assert_equal {D,U} [field_of 0 dead c1 path]
        assert_equal 0 [count_mids -1 dead c1]
        assert_equal 0 [r xlen outbox]
        assert_equal 0 [r -1 xlen outbox]
        assert_equal 0 [r xlen inbox]
    }

    router_stop $rd
    router_stop $ru
}
}
