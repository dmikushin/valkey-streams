# Hierarchical routing (design-docs/hierarchical-routing.md). Three servers,
# each with its own valkey-router:
#   U  locator r      root,     level -2, subscriber r/bob
#   E  locator r/e    under U,  level -1, subscriber r/e/carol
#   D  locator r/d    under U,  level  0, subscriber r/d/alice
# Addresses are locators; a server delivers its own leaves, sends a message
# for a descendant down the child's link and everything else up.

set ::router_ids {0 r/d -1 r/e -2 r}

proc router_start {level {upstream_level ""} {extra {}}} {
    set id [dict get $::router_ids $level]
    set log [tmpfile "router-[string map {/ _} $id].log"]
    set args [list --id $id --host [srv $level host] --port [srv $level port] --block 100 --lock-ttl 2000]
    if {$upstream_level ne ""} {
        lappend args --upstream-host [srv $upstream_level host] --upstream-port [srv $upstream_level port]
    }
    set pid [exec $::VALKEY_ROUTER_BIN {*}$args {*}$extra 2>> $log &]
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

# The client send protocol of the design, on the server at `level`: a local
# leaf with a registration goes straight into its mailbox (plus a wake entry
# when unleased), anything else into the router's inbox; the idempotency key
# is per recipient and lives one hour. (The client library keys it by a
# 16-byte digest of to and mid, see mailbox-probe.c; the server does not care
# which form a client uses, so the test keeps the readable one.)
proc mailbox_send {level mid to from body} {
    set id [dict get $::router_ids $level]
    set leaf [expr {[string match "$id/*" $to] && [string first / [string range $to [string length $id/] end]] < 0}]
    while 1 {
        r $level watch dedup:$to:$mid sub:$to lease:$to
        if {[r $level get dedup:$to:$mid] ne {}} {
            r $level unwatch
            return dup
        }
        set local [expr {$leaf && [r $level exists sub:$to]}]
        set leased [r $level exists lease:$to]
        r $level multi
        r $level set dedup:$to:$mid 1 nx px 3600000
        if {$local} {
            r $level xadd mbox:$to * mid $mid to $to from $from body $body
            if {!$leased} { r $level xadd wake * addr $to }
        } else {
            r $level xadd inbox * mid $mid to $to from $from body $body
        }
        if {[r $level exec] ne {}} { return sent }
    }
}

# Number of entries of a stream whose `field` (default mid) is in `values`.
proc count_field {level stream values {field mid}} {
    set n 0
    foreach entry [r $level xrange $stream - +] {
        set f [lindex $entry 1]
        if {[dict exists $f $field] && [lsearch -exact $values [dict get $f $field]] >= 0} { incr n }
    }
    return $n
}

proc count_mids {level stream mids} {
    return [count_field $level $stream $mids mid]
}

proc field_of {level stream mid field} {
    foreach entry [r $level xrange $stream - +] {
        set f [lindex $entry 1]
        if {[dict exists $f mid] && [dict get $f mid] eq $mid && [dict exists $f $field]} { return [dict get $f $field] }
    }
    return {}
}

# Stream lengths on all servers, for failure messages.
proc router_state {} {
    set out {}
    foreach level {0 -1 -2} {
        foreach stream {inbox outbox dead} {
            lappend out "[dict get $::router_ids $level]:$stream=[r $level xlen $stream]"
        }
    }
    return [join $out " "]
}

proc wait_delivered {level stream mids what} {
    wait_for_condition 100 100 {
        [count_mids $level $stream $mids] == [llength $mids]
    } else {
        fail "$what: [count_mids $level $stream $mids]/[llength $mids] delivered; [router_state]"
    }
}

set aof_overrides {appendonly yes appendfsync always}

start_server [list tags {"router external:skip"} overrides $aof_overrides] {
start_server [list overrides $aof_overrides] {
start_server [list overrides $aof_overrides] {
    # The routers work in database 0; the test clients start in database 9.
    foreach level {0 -1 -2} { r $level select 0 }
    r -2 set child:r/d 1
    r -2 set child:r/e 1
    r -2 set sub:r/bob 1
    r -1 set sub:r/e/carol 1
    r set sub:r/d/alice 1
    set ru [router_start -2]
    set re [router_start -1 -2]
    set rd [router_start 0 -2]

    test {Router: a message for a local subscriber stays local} {
        assert_equal sent [mailbox_send 0 l1 r/d/alice r/d/alice hello]
        assert_equal 1 [count_mids 0 mbox:r/d/alice l1]
        assert_equal 1 [r xlen wake]
        after 300
        assert_equal 0 [r xlen inbox]
        assert_equal 0 [r xlen outbox]
        assert_equal 0 [r -2 xlen inbox]
    }

    test {Router: a message for the upstream's subscriber goes up exactly once} {
        assert_equal sent [mailbox_send 0 u1 r/bob r/d/alice hi]
        assert_equal dup [mailbox_send 0 u1 r/bob r/d/alice hi]
        wait_delivered -2 mbox:r/bob u1 "u1"
        # A second copy in the outbox, as left by a router that crashed between
        # the upstream's EXEC and its own XACK: fwd:<to>:<mid> stops it.
        r xadd outbox * mid u1 to r/bob from r/d/alice body hi path r/d hops 1
        wait_for_condition 50 100 {[r xlen outbox] == 0} else { fail "copy not consumed" }
        after 300
        assert_equal 1 [count_mids -2 mbox:r/bob u1]
        assert_equal r/d [field_of -2 mbox:r/bob u1 path]
        assert_equal 1 [field_of -2 mbox:r/bob u1 hops]
        assert_equal 0 [lindex [r xpending outbox router] 0]
        assert_equal 0 [r -2 xlen inbox]
    }

    test {Router: a message for a child's subscriber goes down exactly once} {
        assert_equal sent [mailbox_send -2 d1 r/d/alice r/bob down]
        wait_delivered 0 mbox:r/d/alice d1 "d1"
        after 300
        assert_equal 1 [count_mids 0 mbox:r/d/alice d1]
        assert_equal r [field_of 0 mbox:r/d/alice d1 path]
        assert_equal 0 [r -2 xlen down:r/d]
        assert_equal 0 [lindex [r -2 xpending down:r/d router] 0]
    }

    test {Router: a message for a sibling's subscriber goes up, then down} {
        assert_equal sent [mailbox_send 0 s1 r/e/carol r/d/alice sibling]
        wait_delivered -1 mbox:r/e/carol s1 "s1"
        assert_equal {r/d,r} [field_of -1 mbox:r/e/carol s1 path]
        assert_equal 2 [field_of -1 mbox:r/e/carol s1 hops]
        assert_equal 0 [r xlen outbox]
        assert_equal 0 [r -2 xlen down:r/e]
    }

    test {Router: one mid to several recipients reaches each of them} {
        mailbox_send 0 f1 r/bob r/d/alice fanout
        mailbox_send 0 f1 r/e/carol r/d/alice fanout
        mailbox_send 0 f1 r/d/alice r/d/alice fanout
        wait_delivered -2 mbox:r/bob f1 "f1 to r/bob"
        wait_delivered -1 mbox:r/e/carol f1 "f1 to r/e/carol"
        assert_equal 1 [count_mids 0 mbox:r/d/alice f1]
    }

    test {Router: the downstream acknowledges on acceptance and keeps custody while the upstream is down} {
        catch {r -2 shutdown}
        set up {}
        set side {}
        for {set i 0} {$i < 30} {incr i} {
            lappend up a$i
            lappend side b$i
            assert_equal sent [mailbox_send 0 a$i r/bob r/d/alice m$i]
            assert_equal sent [mailbox_send 0 b$i r/e/carol r/d/alice m$i]
        }
        # Stay down longer than the 2 s router-lock lease, so that U comes back
        # from its AOF with the lock already expired and U's router has to
        # take it again before it routes.
        after 2500
        assert_equal 60 [r xlen outbox]
        restart_server -2 true false
        r -2 select 0
        wait_delivered -2 mbox:r/bob $up "backlog to r/bob"
        wait_delivered -1 mbox:r/e/carol $side "backlog to r/e/carol"
        after 300
        foreach mid $up { assert_equal 1 [count_mids -2 mbox:r/bob $mid] }
        foreach mid $side { assert_equal 1 [count_mids -1 mbox:r/e/carol $mid] }
        assert_equal 0 [r xlen outbox]
    }

    test {Router: a restarted router resumes the entries pending from its predecessor} {
        router_stop $rd KILL
        set mids {}
        for {set i 0} {$i < 10} {incr i} {
            lappend mids p$i
            mailbox_send 0 p$i r/bob r/d/alice x
        }
        # Route them by hand into the outbox and leave them in the PEL, as a
        # router killed after reading them would.
        foreach entry [r xrange inbox - +] {
            set f [lindex $entry 1]
            r xadd outbox * {*}$f path r/d hops 1
            r xdel inbox [lindex $entry 0]
        }
        r xreadgroup group router router count 10 streams outbox >
        assert_equal 10 [lindex [r xpending outbox router] 0]
        set rd [router_start 0 -2]
        wait_delivered -2 mbox:r/bob $mids "pending entries"
        wait_for_condition 50 100 {[lindex [r xpending outbox router] 0] == 0} else { fail "PEL not drained" }
    }

    test {Router: only one router runs per server} {
        set second [router_start 0 -2]
        wait_for_condition 50 100 {
            [string match "*another router holds router-lock*" [exec cat [lindex $second 1]]]
        } else {
            fail "second router did not wait for the lock"
        }
        router_stop $second
    }

    test {Router: an unknown leaf is dead-lettered and bounced to the sender} {
        mailbox_send -1 n1 r/d/nobody r/e/carol x
        wait_for_condition 50 100 {
            [count_mids 0 dead n1] == 1
        } else {
            fail "n1 not dead-lettered at r/d: [router_state]"
        }
        assert_equal unknown [field_of 0 dead n1 reason]
        assert_equal r/d [field_of 0 dead n1 at]
        # The bounce travels up and down again to the sender's mailbox on E.
        wait_for_condition 50 100 {
            [count_field -1 mbox:r/e/carol n1 orig_mid] == 1
        } else {
            fail "bounce not delivered: [router_state]"
        }
        set b bounce:r/d/nobody,n1
        assert_equal bounce [field_of -1 mbox:r/e/carol $b kind]
        assert_equal unknown [field_of -1 mbox:r/e/carol $b reason]
        assert_equal r/d/nobody [field_of -1 mbox:r/e/carol $b orig_to]
        assert_equal x [field_of -1 mbox:r/e/carol $b orig_body]
        assert_equal r/d [field_of -1 mbox:r/e/carol $b from]
    }

    test {Router: the root bounces an address outside its tree} {
        mailbox_send 0 o1 other/x r/d/alice x
        wait_for_condition 50 100 {
            [count_mids -2 dead o1] == 1 && [count_field 0 mbox:r/d/alice o1 orig_mid] == 1
        } else {
            fail "o1 not dead-lettered and bounced: [router_state]"
        }
        assert_equal noroute [field_of -2 dead o1 reason]
        assert_equal noroute [field_of 0 mbox:r/d/alice bounce:other/x,o1 reason]
    }

    test {Router: a child that is not registered gets noroute} {
        mailbox_send 0 c1 r/zz/agent r/d/alice x
        wait_for_condition 50 100 {
            [count_mids -2 dead c1] == 1 && [count_field 0 mbox:r/d/alice c1 orig_mid] == 1
        } else {
            fail "c1 not dead-lettered and bounced: [router_state]"
        }
        assert_equal noroute [field_of -2 dead c1 reason]
    }

    test {Router: malformed locators and a NUL byte in an address are refused, not misrouted} {
        # A NUL inside to would cut the address short in C: r/d/alice\0x must
        # not be delivered to r/d/alice.
        foreach {mid to} [list v1 "r/d/alice\x00x" v2 "r//x" v3 "r/d/" v4 "r,d/x"] {
            mailbox_send 0 $mid $to r/d/alice x
        }
        wait_for_condition 50 100 {
            [count_mids 0 dead {v1 v2 v3 v4}] == 4
        } else {
            fail "not all refused: [router_state]"
        }
        foreach mid {v1 v2 v3 v4} { assert_equal invalid [field_of 0 dead $mid reason] }
        assert_equal 0 [count_mids 0 mbox:r/d/alice {v1 v2 v3 v4}]
        # each is bounced to the sender
        wait_for_condition 50 100 {
            [count_field 0 mbox:r/d/alice {v1 v2 v3 v4} orig_mid] == 4
        } else {
            fail "not all bounced"
        }
    }

    test {Router: a bounce is never bounced} {
        # The sender does not exist either: the message and its bounce both
        # end in dead, and nothing more is generated.
        mailbox_send 0 g1 r/d/nobody r/d/ghost x
        set b bounce:r/d/nobody,g1
        wait_for_condition 50 100 {
            [count_mids 0 dead g1] == 1 && [count_mids 0 dead $b] == 1
        } else {
            fail "g1 and its bounce not both dead-lettered: [router_state]"
        }
        after 500
        assert_equal unknown [field_of 0 dead $b reason]
        assert_equal 0 [count_field 0 dead $b orig_mid]
        assert_equal 0 [r xlen inbox]
    }

    test {Router: a target key of the wrong type dead-letters and bounces the message} {
        r -2 set sub:r/wt 1
        r -2 set mbox:r/wt not-a-stream
        mailbox_send 0 w1 r/wt r/d/alice x
        wait_for_condition 50 100 {
            [count_mids -2 dead w1] == 1 && [count_field 0 mbox:r/d/alice w1 orig_mid] == 1
        } else {
            fail "w1 not dead-lettered and bounced: [router_state]"
        }
        assert_equal wrongtype [field_of -2 dead w1 reason]
        assert_equal not-a-stream [r -2 get mbox:r/wt]
    }

    test {Router: message bodies are forwarded byte for byte} {
        set body "a\x00b\r\n\xffz"
        mailbox_send 0 bin1 r/e/carol r/d/alice $body
        wait_delivered -1 mbox:r/e/carol bin1 "bin1"
        assert_equal $body [field_of -1 mbox:r/e/carol bin1 body]
    }

    test {Router: a stalled router whose lock was taken over stops routing} {
        set stalled [lindex $rd 0]
        exec kill -STOP $stalled
        # Let its 2 s lease lapse, then start its successor.
        after 2500
        set rd [router_start 0 -2]
        set mids {}
        for {set i 0} {$i < 10} {incr i} {
            lappend mids s$i
            mailbox_send 0 s$i r/bob r/d/alice x
        }
        exec kill -CONT $stalled
        wait_for_condition 50 100 {
            [catch {exec ps -o stat= -p $stalled} st] || [string match Z* $st]
        } else {
            fail "the stalled router kept running after losing router-lock"
        }
        wait_delivered -2 mbox:r/bob $mids "messages after the takeover"
        foreach mid $mids { assert_equal 1 [count_mids -2 mbox:r/bob $mid] }
    }

    test {Router: a full link refuses further messages with linkfull and bounces them} {
        router_stop $rd
        set rd [router_start 0 -2 {--link-max-len 3}]
        catch {r -2 shutdown}
        set mids {}
        for {set i 0} {$i < 6} {incr i} {
            lappend mids lf$i
            mailbox_send 0 lf$i r/bob r/d/alice x
        }
        wait_for_condition 50 100 {
            [count_mids 0 dead $mids] == 3 && [count_field 0 mbox:r/d/alice $mids orig_mid] == 3
        } else {
            fail "linkfull not applied: [count_mids 0 dead $mids] dead"
        }
        assert_equal 3 [r xlen outbox]
        assert_equal linkfull [field_of 0 dead lf5 reason]
        restart_server -2 true false
        r -2 select 0
        wait_for_condition 100 100 {
            [count_mids -2 mbox:r/bob $mids] == 3 && [r xlen outbox] == 0
        } else {
            fail "the 3 queued messages were not delivered: [count_mids -2 mbox:r/bob $mids] [router_state]"
        }
        router_stop $rd
        set rd [router_start 0 -2]
    }

    test {Router: a forwarding loop is refused} {
        # Misconfigure U to forward to D: an address outside the tree goes
        # D -> U -> D, which D refuses because its id is in the path.
        router_stop $ru
        set ru [router_start -2 0]
        mailbox_send 0 lp1 elsewhere/x r/d/alice x
        wait_for_condition 50 100 {
            [count_mids 0 dead lp1] == 1
        } else {
            fail "loop not detected: [router_state]"
        }
        assert_equal loop [field_of 0 dead lp1 reason]
        assert_equal {r/d,r} [field_of 0 dead lp1 path]
        wait_for_condition 50 100 {
            [count_field 0 mbox:r/d/alice lp1 orig_mid] == 1
        } else {
            fail "loop not bounced: [router_state]"
        }
        assert_equal 0 [r xlen outbox]
        assert_equal 0 [r -2 xlen outbox]
        router_stop $ru
        set ru [router_start -2]
    }

    router_stop $rd
    router_stop $re
    router_stop $ru
}
}
}

# The sweep, with every period shortened: history kept 2 s, link entries
# expire at 2 s - 1 s, alerts after 0.5 s.
set ::sweep_args {--sweep-interval 200 --expire-margin 1000 --retention 2000 --alert-age 500 --mem-alert-pct 1}

start_server [list tags {"router external:skip"} overrides $aof_overrides] {
start_server [list overrides $aof_overrides] {
    set ::router_ids {0 r/d -1 r}
    foreach level {0 -1} { r $level select 0 }
    r -1 set child:r/d 1
    r -1 set sub:r/bob 1
    r set sub:r/d/alice 1
    # 1 % of 10 MB is reached by any server, whatever its allocator
    r config set maxmemory 10mb
    set ru [router_start -1 {} $::sweep_args]
    set rd [router_start 0 -1 $::sweep_args]

    test {Sweep: a link entry older than the retention minus the margin expires and is bounced} {
        catch {r -1 shutdown}
        mailbox_send 0 e1 r/bob r/d/alice x
        wait_for_condition 50 100 {[r xlen outbox] == 1} else { fail "e1 not queued" }
        wait_for_condition 60 100 {
            [count_mids 0 dead e1] == 1 && [count_field 0 mbox:r/d/alice e1 orig_mid] == 1
        } else {
            fail "e1 not expired and bounced"
        }
        assert_equal expired [field_of 0 dead e1 reason]
        assert_equal 0 [r xlen outbox]
        assert_match "*ALERT *outbox: oldest entry is*" [exec cat [lindex $rd 1]]
        restart_server -1 true false
        r -1 select 0
    }

    test {Sweep: an unleased mailbox with unread entries is woken again on every sweep} {
        r del wake
        r xadd mbox:r/d/alice * mid w1 to r/d/alice from r/bob body x
        wait_for_condition 50 100 {
            [count_field 0 wake sweep reason] >= 2
        } else {
            fail "no repeated sweep wake"
        }
        r set lease:r/d/alice agent px 60000
        after 500
        set last [lindex [lindex [r xrevrange wake + - count 1] 0] 0]
        after 1000
        assert_equal {} [r xrange wake ($last +]
        r del lease:r/d/alice
    }

    test {Sweep: history older than the retention is trimmed, orphaned mailboxes are removed} {
        r xadd mbox:r/d/alice * mid old1 to r/d/alice from r/bob body x
        r xadd mbox:r/d/gone * mid old2 to r/d/gone from r/bob body x
        r xadd dead * mid old3 reason test
        wait_for_condition 60 100 {
            [count_mids 0 mbox:r/d/alice old1] == 0 && [r exists mbox:r/d/gone] == 0 && [count_mids 0 dead old3] == 0
        } else {
            fail "retention not applied"
        }
        # A registered address keeps its (now empty) mailbox and its groups.
        assert_equal 1 [r exists sub:r/d/alice]
    }

    test {Sweep: a registration expires with its lease, then mail for it bounces} {
        # The client protocol registers with PX = retention and refreshes it
        # with every lease renewal; nothing renews this one.
        r set sub:r/d/tmp agent-tmp px 300
        after 500
        mailbox_send 0 t1 r/d/tmp r/d/alice x
        wait_for_condition 50 100 {
            [count_mids 0 dead t1] == 1
        } else {
            fail "t1 not dead-lettered"
        }
        assert_equal unknown [field_of 0 dead t1 reason]
    }

    test {Sweep: memory above the alert threshold is reported} {
        wait_for_condition 50 100 {
            [string match "*ALERT used_memory*of maxmemory*" [exec cat [lindex $rd 1]]]
        } else {
            fail "no memory alert"
        }
    }

    router_stop $rd
    router_stop $ru
}
}

# The child authenticates to its parent as a restricted ACL user (design:
# "Security and operations").
start_server [list tags {"router external:skip"} overrides $aof_overrides] {
start_server [list overrides $aof_overrides] {
    set ::router_ids {0 r/d -1 r}
    foreach level {0 -1} { r $level select 0 }
    r -1 set child:r/d 1
    r -1 set sub:r/bob 1
    r set sub:r/d/alice 1
    r -1 acl setuser link-r/d on >link-secret resetkeys ~inbox ~fwd:* ~down:r/d -@all \
        +xadd +set +get +del +type +xlen +watch +unwatch +multi +exec \
        +xreadgroup +xack +xdel +xgroup|create +ping +hello +auth
    set passfile [tmpfile link-pass]
    set fd [open $passfile w]
    puts $fd link-secret
    close $fd
    set ru [router_start -1]
    set rd [router_start 0 -1 [list --upstream-user link-r/d --upstream-pass-file $passfile]]

    test {ACL link user: both directions work with the restricted user} {
        mailbox_send 0 acl-up r/bob r/d/alice x
        mailbox_send -1 acl-down r/d/alice r/bob x
        wait_delivered -1 mbox:r/bob acl-up "acl-up"
        wait_delivered 0 mbox:r/d/alice acl-down "acl-down"
        assert_no_match "*NOPERM*" [exec cat [lindex $rd 1]]
    }

    test {ACL link user: it cannot read mailboxes or another child's link} {
        set c [valkey [srv -1 host] [srv -1 port] 0 $::tls]
        $c auth link-r/d link-secret
        assert_error "*NOPERM*" {$c xrange mbox:r/bob - +}
        assert_error "*NOPERM*" {$c xreadgroup group router router streams down:r/e >}
        assert_error "*NOPERM*" {$c get sub:r/bob}
        assert_error "*NOPERM*" {$c flushall}
        $c close
    }

    router_stop $rd
    router_stop $ru
}
}

# Three levels: r <- r/a <- r/a/b, and r <- r/c. Subscribers r/bob, r/a/z,
# r/a/b/x, r/c/y. The routing rules are the same at every level; these tests
# check that messages climb exactly to the lowest common ancestor and descend.
start_server [list tags {"router external:skip"} overrides $aof_overrides] {
start_server [list overrides $aof_overrides] {
start_server [list overrides $aof_overrides] {
start_server [list overrides $aof_overrides] {
    set ::router_ids {-3 r -2 r/a -1 r/a/b 0 r/c}
    foreach level {0 -1 -2 -3} { r $level select 0 }
    r -3 set child:r/a 1
    r -3 set child:r/c 1
    r -3 set sub:r/bob 1
    r -2 set child:r/a/b 1
    r -2 set sub:r/a/z 1
    r -1 set sub:r/a/b/x 1
    r set sub:r/c/y 1
    set routers [list [router_start -3] [router_start -2 -3] [router_start -1 -2] [router_start 0 -3]]

    test {Deep tree: two levels up and one down, to another branch} {
        mailbox_send -1 x1 r/c/y r/a/b/x x
        wait_delivered 0 mbox:r/c/y x1 "x1"
        assert_equal {r/a/b,r/a,r} [field_of 0 mbox:r/c/y x1 path]
        assert_equal 3 [field_of 0 mbox:r/c/y x1 hops]
    }

    test {Deep tree: one level up and two down} {
        mailbox_send 0 y1 r/a/b/x r/c/y x
        wait_delivered -1 mbox:r/a/b/x y1 "y1"
        assert_equal {r/c,r,r/a} [field_of -1 mbox:r/a/b/x y1 path]
    }

    test {Deep tree: two levels down from the root, two up to the root} {
        mailbox_send -3 z1 r/a/b/x r/bob x
        mailbox_send -1 z2 r/bob r/a/b/x x
        wait_delivered -1 mbox:r/a/b/x z1 "z1"
        wait_delivered -3 mbox:r/bob z2 "z2"
        assert_equal {r,r/a} [field_of -1 mbox:r/a/b/x z1 path]
        assert_equal {r/a/b,r/a} [field_of -3 mbox:r/bob z2 path]
    }

    test {Deep tree: a message stops at the middle server it is addressed to} {
        mailbox_send -1 m1 r/a/z r/a/b/x x
        wait_delivered -2 mbox:r/a/z m1 "m1"
        assert_equal r/a/b [field_of -2 mbox:r/a/z m1 path]
        after 300
        assert_equal 0 [r -3 xlen inbox]
    }

    test {Deep tree: an unknown child of a middle server is refused there and bounced two levels} {
        mailbox_send 0 q1 r/a/q/w r/c/y x
        wait_for_condition 50 100 {
            [count_mids -2 dead q1] == 1 && [count_field 0 mbox:r/c/y q1 orig_mid] == 1
        } else {
            fail "q1 not refused at r/a and bounced"
        }
        assert_equal noroute [field_of -2 dead q1 reason]
        assert_equal r/a [field_of -2 dead q1 at]
    }

    test {Deep tree: the middle server goes down; both of its links hold their backlog} {
        catch {r -2 shutdown}
        set ups {}
        set downs {}
        for {set i 0} {$i < 20} {incr i} {
            lappend ups du$i
            lappend downs dd$i
            mailbox_send -1 du$i r/c/y r/a/b/x x
            mailbox_send 0 dd$i r/a/b/x r/c/y x
        }
        after 2500
        restart_server -2 true false
        r -2 select 0
        wait_delivered 0 mbox:r/c/y $ups "backlog up through r/a"
        wait_delivered -1 mbox:r/a/b/x $downs "backlog down through r/a"
        after 300
        foreach mid $ups { assert_equal 1 [count_mids 0 mbox:r/c/y $mid] }
        foreach mid $downs { assert_equal 1 [count_mids -1 mbox:r/a/b/x $mid] }
    }

    foreach rt $routers { router_stop $rt }
}
}
}
}
