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

# Delivery as the operator does it, on the server at `level` (agents post
# through the router, section 12): a local leaf with a registration goes
# straight into its mailbox, anything else into the router's inbox; the
# idempotency key is per recipient and lives one hour. (The client library keys it by a
# 16-byte digest of to and mid, see mailbox-probe.c; the server does not care
# which form a client uses, so the test keeps the readable one.)
proc mailbox_send {level mid to from body} {
    set id [dict get $::router_ids $level]
    set leaf [expr {[string match "$id/*" $to] && [string first / [string range $to [string length $id/] end]] < 0}]
    while 1 {
        r $level watch dedup:$to:$mid sub:$to lease:$to radio-on:$to
        if {[r $level get dedup:$to:$mid] ne {}} {
            r $level unwatch
            return dup
        }
        # A leaf somebody listens to (radio) goes through the router, which
        # makes the copies.
        set local [expr {$leaf && [r $level exists sub:$to] && ![r $level exists radio-on:$to]}]
        set leased [r $level exists lease:$to]
        r $level multi
        r $level set dedup:$to:$mid 1 nx px 3600000
        if {$local} {
            r $level xadd mbox:$to * mid $mid to $to from $from body $body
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
    foreach level [dict keys $::router_ids] {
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

# A radio request as the client sends it: into the subscriber's node's inbox;
# waits for the answer in ctl:<from> and returns its fields as a dict.
proc radio {level op from to} {
    set req [format %08x%08x [expr {int(rand()*0xffffffff)}] [expr {int(rand()*0xffffffff)}]]
    r $level xadd inbox * kind radio_$op mid radio-req:$req to $to from $from radio_req $req
    set reply {}
    wait_for_condition 100 100 {
        [set reply [radio_reply $level $from $req]] ne {}
    } else {
        fail "no radio answer to $op $from -> $to: [router_state]"
    }
    return $reply
}

proc radio_reply {level from req} {
    foreach entry [r $level xrange ctl:$from - +] {
        set f [lindex $entry 1]
        if {[dict exists $f radio_req] && [dict get $f radio_req] eq $req} { return $f }
    }
    return {}
}

# Entries of a stream whose `field` equals `value`.
proc entries_with {level stream field value} {
    set out {}
    foreach entry [r $level xrange $stream - +] {
        set f [lindex $entry 1]
        if {[dict exists $f $field] && [dict get $f $field] eq $value} { lappend out $f }
    }
    return $out
}

proc entries_with_after {level stream id field value} {
    set out {}
    foreach entry [r $level xrange $stream ($id +] {
        set f [lindex $entry 1]
        if {[dict exists $f $field] && [dict get $f $field] eq $value} { lappend out $f }
    }
    return $out
}

# A registration as the router writes it on a proven lease: session,
# incarnation, machine, pid, cwd, name, commissioner, and the bound key (a
# registration without one has no commissioner). These tests are about
# routing and authority, not about leasing (vstreams-selftest proves the
# leases): the operator writes the state directly. The key is a valid one (the
# contract's test key "lead"): the router refuses to start on a weak key.
proc register_agent {level address commissioner} {
    r $level set sub:$address $address
    r $level set agent-meta:$address "s-$address\ni\nhost\n1\n/w\n$address\n$commissioner"
    r $level set agent-key:$address 264446b8741470d4b364ef1f8d60753d769e2c4e89af4144876328fe0ec093a1
}

# A control as Mail::post sends it: always into the sender's node inbox.
proc control_send {level mid to from type cid} {
    r $level xadd inbox * kind control mid $mid to $to from $from body "{}" control_type $type control_id $cid
}

proc verdict {level sender mid} {
    foreach entry [r $level xrange ctl:$sender - +] {
        set f [lindex $entry 1]
        if {[dict exists $f control_mid] && [dict get $f control_mid] eq $mid} { return $f }
    }
    return {}
}

proc wait_verdict {level sender mid} {
    wait_for_condition 100 100 {[verdict $level $sender $mid] ne {}} else {
        fail "no verdict on $mid for $sender: [router_state]"
    }
    return [verdict $level $sender $mid]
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

    test {Sweep: an unleased mailbox gets one bounded wake while it is in flight} {
        # The sweep lazily creates Phase-2 message-state for old mailbox rows;
        # an in-flight wake consumes one of the six attempts and is not repeated.
        register_agent 0 r/d/alice ""
        r del wake:host wake-state:w1:r/d/alice message-state:w1
        r xadd mbox:r/d/alice * mid w1 to r/d/alice from r/bob body x
        wait_for_condition 50 100 {
            [llength [entries_with 0 wake:host reason_mid w1]] == 1
        } else {
            fail "no bounded sweep wake: wake:host=[r xrange wake:host - +] meta=[r get agent-meta:r/d/alice]"
        }
        set wake_entry {}
        foreach candidate [r xrange wake:host - +] {
            set fields [lindex $candidate 1]
            if {[dict exists $fields reason_mid] && [dict get $fields reason_mid] eq "w1"} {
                set wake_entry $candidate
                break
            }
        }
        assert {$wake_entry ne {}}
        set wake_id [lindex $wake_entry 0]
        set wake [lindex $wake_entry 1]
        assert_equal r/d/alice [dict get $wake addr]
        assert_equal w1 [dict get $wake reason_mid]
        assert_equal 1 [dict get $wake attempt]
        assert_equal 1 [r exists message-state:w1]
        after 1000
        assert_equal 0 [llength [entries_with_after 0 wake:host $wake_id reason_mid w1]]
        assert {[r get wake-state:w1:r/d/alice] ne {}}
        r set lease:r/d/alice agent px 60000
        after 1000
        assert_equal 0 [llength [entries_with_after 0 wake:host $wake_id reason_mid w1]]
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

    test {ACL link user: the radio works over the restricted link} {
        # subscription on the parent, made from the child; copies come down
        set a [radio 0 subscribe r/d/alice r/bob]
        assert_equal ok [dict get $a radio_status]
        set id [dict get $a radio_sub]
        mailbox_send -1 al1 r/bob r/bob "to bob"
        wait_delivered 0 mbox:r/d/alice radio:$id:al1 "copy over the restricted link"
        assert_no_match "*NOPERM*" [exec cat [lindex $rd 1]]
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

# ---- Radio (design-docs/hierarchical-routing.md, "Radio") ----
# Tree: r (level -2, subscriber r/bob), r/e (-1, r/e/carol, r/e/tia),
# r/d (0, r/d/alice, r/d/sam, r/d/quin).

set radio_args {--sweep-interval 200}

start_server [list tags {"router radio external:skip"} overrides $aof_overrides] {
start_server [list overrides $aof_overrides] {
start_server [list overrides $aof_overrides] {
    set ::router_ids {0 r/d -1 r/e -2 r}
    foreach level {0 -1 -2} { r $level select 0 }
    r -2 set child:r/d 1
    r -2 set child:r/e 1
    r -2 set sub:r/bob 1
    foreach a {r/e/carol r/e/tia} { r -1 set sub:$a 1 }
    foreach a {r/d/alice r/d/sam r/d/quin} { r set sub:$a 1 }
    set routers [list [router_start -2 {} $radio_args] [router_start -1 -2 $radio_args] [router_start 0 -2 $radio_args]]

    test {Radio: a subscriber on the same node gets a copy with its own mid and provenance} {
        set a [radio 0 subscribe r/d/sam r/d/alice]
        assert_equal ok [dict get $a radio_status]
        assert_equal 1 [dict get $a radio_created]
        assert_equal 0 [dict get $a radio_backlog]
        set id [dict get $a radio_sub]
        # the answer went to the control stream, never to the mailbox
        assert_equal 0 [r exists mbox:r/d/sam]
        mailbox_send -2 t1 r/d/alice r/bob hello
        wait_delivered 0 mbox:r/d/alice t1 "t1 original"
        wait_delivered 0 mbox:r/d/sam radio:$id:t1 "t1 copy"
        set c [lindex [entries_with 0 mbox:r/d/sam mid radio:$id:t1] 0]
        assert_equal r/d/sam [dict get $c to]
        assert_equal r/bob [dict get $c from]
        assert_equal hello [dict get $c body]
        assert_equal $id [dict get $c radio_sub]
        assert_equal t1 [dict get $c radio_src]
        assert_equal r/d/alice [dict get $c radio_to]
        assert_equal 1 [count_mids 0 mbox:r/d/alice t1]
    }

    test {Radio: across nodes the subscription lives on the target's node} {
        set a [radio 0 subscribe r/d/sam r/e/carol]
        set id [dict get $a radio_sub]
        assert_match "*$id*r/d/sam*" [r -1 get radio-subs:r/e/carol]
        assert_equal 1 [r -1 exists radio-on:r/e/carol]
        assert_equal 0 [r exists radio-subs:r/e/carol]
        mailbox_send 0 x1 r/e/carol r/d/alice "across"
        wait_delivered -1 mbox:r/e/carol x1 "x1 original"
        wait_delivered 0 mbox:r/d/sam radio:$id:x1 "x1 copy across nodes"
        assert_equal r/e/carol [dict get [lindex [entries_with 0 mbox:r/d/sam mid radio:$id:x1] 0] radio_to]
        # the mirror on the subscriber's node
        assert_match "*$id*r/e/carol*" [r get radio-mine:r/d/sam]
    }

    test {Radio: controls, bounces and copies are never copied} {
        set q [radio 0 subscribe r/d/quin r/d/sam]
        set qid [dict get $q radio_sub]
        # a control to carol from her commissioner: delivered, not copied to sam
        register_agent -1 r/e/carol r/bob
        control_send -1 k1 r/e/carol r/bob shutdown_request stop-k1
        # a bounce to carol (her message to a nobody)
        mailbox_send -1 b1 r/e/nobody r/e/carol x
        # text to carol: copied to sam; that copy is not copied on to quin
        mailbox_send -2 x2 r/e/carol r/bob x
        set sid [dict get [radio 0 subscribe r/d/sam r/e/carol] radio_sub]
        wait_delivered 0 mbox:r/d/sam radio:$sid:x2 "x2 copy"
        set state [r get message-state:radio:$sid:x2]
        assert_match "5:r/bob,7:r/d/sam,*7:pending,0:,0:,*2:x2,5:r/bob," $state
        wait_for_condition 50 100 {
            [count_field -1 mbox:r/e/carol b1 orig_mid] == 1 && [count_mids -1 mbox:r/e/carol k1] == 1
        } else {
            fail "control or bounce not delivered to carol"
        }
        after 500
        assert_equal 0 [count_field 0 mbox:r/d/sam k1 radio_src]
        assert_equal 0 [llength [entries_with 0 mbox:r/d/sam kind bounce]]
        assert_equal 0 [llength [entries_with 0 mbox:r/d/quin radio_to r/d/sam]]
        # but text addressed to sam itself is copied to quin
        mailbox_send -2 s1 r/d/sam r/bob x
        wait_delivered 0 mbox:r/d/quin radio:$qid:s1 "s1 copy to quin"
    }

    test {Radio: replying to a copy answers as the subscriber, not as the recipient} {
        set sid [dict get [radio 0 subscribe r/d/sam r/e/carol] radio_sub]
        set c [lindex [entries_with 0 mbox:r/d/sam mid radio:$sid:x1] 0]
        set before [r -1 xlen mbox:r/e/carol]
        mailbox_send 0 re1 [dict get $c from] r/d/sam "reply"
        wait_delivered 0 mbox:r/d/alice re1 "reply to the original sender"
        assert_equal r/d/sam [field_of 0 mbox:r/d/alice re1 from]
        after 300
        assert_equal $before [r -1 xlen mbox:r/e/carol]
    }

    test {Radio: subscribe again is idempotent} {
        set a [radio 0 subscribe r/d/sam r/e/carol]
        set b [radio 0 subscribe r/d/sam r/e/carol]
        assert_equal 0 [dict get $b radio_created]
        assert_equal 0 [dict get $b radio_backlog]
        assert_equal [dict get $a radio_sub] [dict get $b radio_sub]
    }

    test {Radio: subscribing copies the target's unacknowledged text backlog, once} {
        foreach m {k1 k2 k3 k4} { mailbox_send -2 $m r/e/tia r/bob "backlog $m" }
        wait_delivered -1 mbox:r/e/tia {k1 k2 k3 k4} "tia's backlog"
        register_agent -1 r/e/tia r/bob
        control_send -1 kc r/e/tia r/bob shutdown_request stop-kc
        wait_delivered -1 mbox:r/e/tia kc "tia's control"
        # tia's reader has read two and acknowledged one
        r -1 xgroup create mbox:r/e/tia agent 0
        set read [r -1 xreadgroup group agent c count 2 streams mbox:r/e/tia >]
        r -1 xack mbox:r/e/tia agent [lindex [lindex [lindex [lindex $read 0] 1] 0] 0]
        set a [radio 0 subscribe r/d/sam r/e/tia]
        # k2 (read, not acknowledged), k3 and k4 (unread); not k1, not the control
        assert_equal 3 [dict get $a radio_backlog]
        set id [dict get $a radio_sub]
        wait_delivered 0 mbox:r/d/sam [list radio:$id:k2 radio:$id:k3 radio:$id:k4] "backlog copies"
        after 300
        assert_equal 0 [count_mids 0 mbox:r/d/sam radio:$id:k1]
        assert_equal 0 [llength [entries_with 0 mbox:r/d/sam radio_src kc]]
        # a second subscribe does not copy again
        assert_equal 0 [dict get [radio 0 subscribe r/d/sam r/e/tia] radio_backlog]
        after 300
        assert_equal 1 [count_mids 0 mbox:r/d/sam radio:$id:k3]
    }

    test {Radio: messages racing the subscription are copied exactly once} {
        set rd [valkey_deferring_client -1]
        $rd select 0
        $rd read
        # 200 messages into the router's inbox of r/e while the subscription
        # is being created there
        for {set i 0} {$i < 200} {incr i} {
            $rd xadd inbox * mid race$i to r/e/carol from r/bob body x
        }
        set id [dict get [radio 0 subscribe r/d/alice r/e/carol] radio_sub]
        for {set i 0} {$i < 200} {incr i} { $rd read }
        $rd close
        set mids {}
        for {set i 0} {$i < 200} {incr i} { lappend mids radio:$id:race$i }
        # carol has no reader: every one of them is unacknowledged, so each is
        # copied - by the backlog or live, never both
        wait_delivered 0 mbox:r/d/alice $mids "race copies"
        after 500
        set seen [dict create]
        foreach entry [r xrange mbox:r/d/alice - +] {
            dict incr seen [dict get [lindex $entry 1] mid]
        }
        foreach m $mids { assert_equal 1 [dict get $seen $m] }
    }

    test {Radio: unsubscribe stops new copies only} {
        set id [dict get [radio 0 subscribe r/d/sam r/e/carol] radio_sub]
        # copies made before the unsubscription that have not arrived yet:
        # r/d's router (which takes copies down from r) is stopped
        router_stop [lindex $routers 2]
        foreach m {u1 u2} { mailbox_send -2 $m r/e/carol r/bob x }
        wait_for_condition 50 100 {
            [count_mids -2 down:r/d [list radio:$id:u1 radio:$id:u2]] == 2
        } else {
            fail "copies not queued for r/d: [router_state] carol=[r -1 xrange mbox:r/e/carol - +] subs=[r -1 get radio-subs:r/e/carol] r/e outbox=[r -1 xrange outbox - +] r inbox=[r -2 xrange inbox - +] down:r/d=[r -2 xrange down:r/d - +]"
        }
        # the unsubscription, as it arrives on carol's node (from r/d it would
        # need the stopped router)
        r -1 xadd inbox * kind radio_unsubscribe mid radio-req:un1 to r/e/carol from r/d/sam radio_req un1 path r/d,r hops 2
        # sam's record: ..., 7:r/d/sam, <created>, 1:0 (inactive), ...
        wait_for_condition 50 100 {
            [string match "*7:r/d/sam,13:?????????????,1:0,*" [r -1 get radio-subs:r/e/carol]]
        } else {
            fail "unsubscription not handled: [r -1 get radio-subs:r/e/carol]"
        }
        mailbox_send -2 u3 r/e/carol r/bob x
        wait_delivered -1 mbox:r/e/carol {u1 u2 u3} "carol's mail"
        lset routers 2 [router_start 0 -2 $radio_args]
        wait_delivered 0 mbox:r/d/sam [list radio:$id:u1 radio:$id:u2] "copies accepted before the unsubscription"
        after 500
        assert_equal 0 [count_mids 0 mbox:r/d/sam radio:$id:u3]
        # the answer reached sam's node; a second unsubscribe removes nothing
        wait_for_condition 50 100 {[radio_reply 0 r/d/sam un1] ne {}} else { fail "no answer to the unsubscription" }
        assert_equal 1 [dict get [radio_reply 0 r/d/sam un1] radio_removed]
        set b [radio 0 unsubscribe r/d/sam r/e/carol]
        assert_equal 0 [dict get $b radio_removed]
        assert_equal $id [dict get $b radio_sub]
        assert_match "*$id*r/e/carol*" [r get radio-mine:r/d/sam]
    }

    test {Radio: resubscribing reactivates the same subscription without copying again} {
        set a [radio 0 subscribe r/d/sam r/e/carol]
        assert_equal 1 [dict get $a radio_created]
        set id [dict get $a radio_sub]
        # carol's earlier mail (u1, u2 copied before; u3 sent while inactive)
        # is unacknowledged: only what came after the deactivation is new
        assert_equal 1 [dict get $a radio_backlog]
        wait_delivered 0 mbox:r/d/sam radio:$id:u3 "u3 by the reactivation"
        after 300
        assert_equal 1 [count_mids 0 mbox:r/d/sam radio:$id:u1]
    }

    test {Radio: a target on an unknown node is refused with an error answer, not a bounce} {
        set req nr1
        r xadd inbox * kind radio_subscribe mid radio-req:$req to r/zz/x from r/d/sam radio_req $req
        wait_for_condition 50 100 {[radio_reply 0 r/d/sam $req] ne {}} else { fail "no error answer" }
        set a [radio_reply 0 r/d/sam $req]
        assert_equal error [dict get $a radio_status]
        assert_equal noroute [dict get $a radio_error]
        assert_equal 0 [llength [entries_with 0 mbox:r/d/sam kind bounce]]
        # and subscribing to oneself is refused by the target's node
        r xadd inbox * kind radio_subscribe mid radio-req:self1 to r/d/sam from r/d/sam radio_req self1
        wait_for_condition 50 100 {[radio_reply 0 r/d/sam self1] ne {}} else { fail "no answer" }
        assert_equal error [dict get [radio_reply 0 r/d/sam self1] radio_status]
        # an unregistered subscriber is refused on its own node
        r xadd inbox * kind radio_subscribe mid radio-req:gh1 to r/e/carol from r/d/ghost radio_req gh1
        wait_for_condition 50 100 {[radio_reply 0 r/d/ghost gh1] ne {}} else { fail "no answer to the ghost" }
        assert_equal "unregistered subscriber" [dict get [radio_reply 0 r/d/ghost gh1] radio_error]
        assert_no_match "*r/d/ghost*" [r -1 get radio-subs:r/e/carol]
    }

    test {Radio: radio_* fields in a source never reach a copy, and do not stop the fan-out} {
        set id [dict get [radio 0 subscribe r/d/quin r/e/tia] radio_sub]
        r -2 xadd inbox * mid sp1 to r/e/tia from r/bob body x radio_to FAKE radio_src FAKE radio_expires 1
        wait_delivered 0 mbox:r/d/quin radio:$id:sp1 "copy of the spoofing message"
        foreach entry [r xrange mbox:r/d/quin - +] {
            set f [lindex $entry 1]
            if {[dict get $f mid] ne "radio:$id:sp1"} continue
            # one of each, the router's
            assert_equal 1 [llength [lsearch -all -exact $f radio_to]]
            assert_equal 1 [llength [lsearch -all -exact $f radio_src]]
            assert_equal 1 [llength [lsearch -all -exact $f radio_expires]]
            assert_equal r/e/tia [dict get $f radio_to]
            assert_equal sp1 [dict get $f radio_src]
        }
    }

    test {Radio: two subscribers of one target each get their own copy} {
        set a [dict get [radio 0 subscribe r/d/alice r/e/tia] radio_sub]
        set b [dict get [radio 0 subscribe r/d/sam r/e/tia] radio_sub]
        assert {$a ne $b}
        mailbox_send -2 two1 r/e/tia r/bob x
        wait_delivered 0 mbox:r/d/alice radio:$a:two1 "alice's copy"
        wait_delivered 0 mbox:r/d/sam radio:$b:two1 "sam's copy"
        assert_equal 1 [count_mids 0 mbox:r/d/alice radio:$a:two1]
        assert_equal 1 [count_mids 0 mbox:r/d/sam radio:$b:two1]
    }

    test {Radio: a never-registered address with a subscriber is a channel} {
        set id [dict get [radio 0 subscribe r/d/sam r/e/chan] radio_sub]
        mailbox_send -2 ch1 r/e/chan r/bob "on the channel"
        wait_delivered 0 mbox:r/d/sam radio:$id:ch1 "channel copy"
        assert_equal 0 [count_mids -1 dead ch1]
        assert_equal 1 [count_mids -1 mbox:r/e/chan ch1]
    }

    test {Radio: the C++ interface subscribes, lists and unsubscribes} {
        set bin [file join $::VALKEY_BIN_DIR vstreams-radio-test]
        if {![file executable $bin]} { skip "$bin not built (BUILD_CLIENT_CXX=OFF)" }
        if {[catch {exec $bin -h [srv 0 host] -p [srv 0 port] -h2 [srv -2 host] -p2 [srv -2 port] 2>@1} out]} {
            fail "vstreams-radio-test failed:\n$out"
        }
        assert_match "*done" [string trim $out]
    }

    foreach rt $routers { router_stop $rt }
}
}
}

start_server [list tags {"router radio external:skip"} overrides $aof_overrides] {
    set ::router_ids {0 r}
    r select 0
    foreach a {r/s r/t} { r set sub:$a 1 }
    # copies live 6 s here: long enough to be delivered on a loaded machine
    set rt [router_start 0 {} {--sweep-interval 200 --retention 6000 --expire-margin 0 --radio-tombstone 1000}]

    test {Radio: a copy that expires unacknowledged is removed and counted} {
        set id [dict get [radio 0 subscribe r/s r/t] radio_sub]
        r xgroup create mbox:r/s agent 0 MKSTREAM
        mailbox_send 0 e1 r/t r/s x
        mailbox_send 0 e2 r/t r/s x
        wait_delivered 0 mbox:r/s [list radio:$id:e1 radio:$id:e2] "copies"
        # the reader acknowledges one of the two
        set read [r xreadgroup group agent c count 1 streams mbox:r/s >]
        r xack mbox:r/s agent [lindex [lindex [lindex [lindex $read 0] 1] 0] 0]
        wait_for_condition 150 100 {
            [r xlen mbox:r/s] == 0
        } else {
            fail "copies not expired"
        }
        # the mirror (id, to, created, active, inactive_at, expired) counts
        # the one that expired unacknowledged
        assert_match "*,1:1,0:,1:1," [r get radio-mine:r/s]
    }

    test {Radio: an inactive subscription is retired after the tombstone period} {
        set id [dict get [radio 0 subscribe r/s r/u] radio_sub]
        set keep [dict get [radio 0 subscribe r/t r/u] radio_sub]
        radio 0 unsubscribe r/s r/u
        assert_match "*$id*" [r get radio-subs:r/u]
        wait_for_condition 50 100 {
            ![string match "*$id*" [r get radio-subs:r/u]] && ![string match "*$id*" [r get radio-mine:r/s]]
        } else {
            fail "inactive subscription not retired"
        }
        # the active one stays, and keeps the target's radio-on flag
        assert_match "*$keep*" [r get radio-subs:r/u]
        assert_equal 1 [r exists radio-on:r/u]
        radio 0 unsubscribe r/t r/u
        wait_for_condition 50 100 {![r exists radio-subs:r/u] && ![r exists radio-on:r/u]} else {
            fail "the last subscription not retired"
        }
    }
    router_stop $rt
}

# ---- Commissioner: control authority (design-docs/hierarchical-routing.md) ----
# Tree: r (level -1) holds the commissioner r/boss; r/d (level 0) holds its
# agent r/d/kid, a peer r/d/peer commissioned by r/boss too, and r/d/solo
# started by hand.

start_server [list tags {"router commissioner external:skip"} overrides $aof_overrides] {
start_server [list overrides $aof_overrides] {
    set ::router_ids {0 r/d -1 r}
    foreach level {0 -1} { r $level select 0 }
    r -1 set child:r/d 1
    register_agent -1 r/boss ""
    register_agent 0 r/d/kid r/boss
    register_agent 0 r/d/peer r/boss
    register_agent 0 r/d/solo ""
    set routers [list [router_start -1] [router_start 0 -1]]

    test {Commissioner: a down control from the commissioner is decided on the recipient's node and accepted} {
        control_send -1 c1 r/d/kid r/boss shutdown_request stop-1
        set v [wait_verdict -1 r/boss c1]
        assert_equal accepted [dict get $v control_status]
        assert_equal r/d [dict get $v from]
        wait_delivered 0 mbox:r/d/kid c1 "the control"
        assert_equal shutdown_request [field_of 0 mbox:r/d/kid c1 control_type]
        # the verdict went to the control stream, never to the mailbox
        assert_equal 0 [r -1 exists mbox:r/boss]
    }

    test {Commissioner: the agent answers its commissioner (up, correlated)} {
        control_send 0 a1 r/boss r/d/kid shutdown_approved stop-1
        assert_equal accepted [dict get [wait_verdict 0 r/d/kid a1] control_status]
        wait_delivered -1 mbox:r/boss a1 "the answer"
        # a second answer to the same request is refused
        control_send 0 a2 r/boss r/d/kid shutdown_rejected stop-1
        set v [wait_verdict 0 r/d/kid a2]
        assert_equal refused [dict get $v control_status]
        assert_match "*correlation_conflict*" [dict get $v control_reason]
    }

    test {Commissioner: a peer is not the commissioner} {
        control_send 0 p1 r/d/kid r/d/peer shutdown_request stop-p
        set v [wait_verdict 0 r/d/peer p1]
        assert_equal refused [dict get $v control_status]
        assert_match "*only from the agent that manages the recipient's lifetime, r/boss, not r/d/peer*" [dict get $v control_reason]
        assert_equal 0 [count_mids 0 mbox:r/d/kid p1]
        # refused controls are answered in the control stream, not bounced
        assert_equal 0 [count_field 0 mbox:r/d/peer p1 orig_mid]
    }

    test {Commissioner: an agent started by hand refuses controls} {
        control_send -1 h1 r/d/solo r/boss shutdown_request stop-h
        set v [wait_verdict -1 r/boss h1]
        assert_equal refused [dict get $v control_status]
        assert_match "*r/d/solo has none*" [dict get $v control_reason]
    }

    test {Commissioner: up requests go to the commissioner only} {
        control_send 0 u1 r/d/peer r/d/kid plan_approval_request plan-1
        set v [wait_verdict 0 r/d/kid u1]
        assert_equal refused [dict get $v control_status]
        assert_match "*lifetime, r/boss, not r/d/peer*" [dict get $v control_reason]
        control_send 0 u2 r/boss r/d/kid plan_approval_request plan-2
        assert_equal accepted [dict get [wait_verdict 0 r/d/kid u2] control_status]
        wait_delivered -1 mbox:r/boss u2 "the request"
        # and its response comes down, correlated
        control_send -1 u3 r/d/kid r/boss plan_approval_response plan-2
        assert_equal accepted [dict get [wait_verdict -1 r/boss u3] control_status]
        wait_delivered 0 mbox:r/d/kid u3 "the response"
    }

    test {Commissioner: a response without a retained request is refused} {
        control_send -1 n1 r/d/kid r/boss permission_response nothing
        set v [wait_verdict -1 r/boss n1]
        assert_equal refused [dict get $v control_status]
        assert_match "*no retained correlated request*" [dict get $v control_reason]
    }

    test {Commissioner: controls are never radio copies} {
        set id [dict get [radio 0 subscribe r/d/peer r/d/kid] radio_sub]
        control_send -1 k1 r/d/kid r/boss shutdown_request stop-k
        assert_equal accepted [dict get [wait_verdict -1 r/boss k1] control_status]
        wait_delivered 0 mbox:r/d/kid k1 "the control"
        after 500
        assert_equal 0 [count_mids 0 mbox:r/d/peer radio:$id:k1]
    }

    foreach rt $routers { router_stop $rt }
}
}

start_server [list tags {"router external:skip"} overrides $aof_overrides] {
    set ::router_ids {0 r}
    r select 0
    test {Router: a weak bound key in the store stops the router at its start, naming the key} {
        # the all-zero key verifies forged signatures (review of C2)
        r set agent-key:r/weak [string repeat 0 64]
        set rt [router_start 0]
        set pid [lindex $rt 0]
        wait_for_condition 100 50 {
            [catch {exec ps -o stat= -p $pid} st] || [string match Z* $st]
        } else {
            fail "the router started with a weak key in the store"
        }
        assert_match "*agent-key:r/weak is not a valid Ed25519 public key*refusing to start*" [exec cat [lindex $rt 1]]
        assert_equal {} [r get router-lock]
        r del agent-key:r/weak
    }
    test {Router: the node id is made once and kept} {
        set rt [router_start 0]
        wait_for_condition 100 50 {[r get node-id] ne {}} else { fail "no node-id" }
        set id [r get node-id]
        assert_match {[0-9a-f]*} $id
        assert_equal 32 [string length $id]
        router_stop $rt
        set rt [router_start 0]
        wait_for_condition 100 50 {[string match "*node id $id*" [exec cat [lindex $rt 1]]]} else {
            fail "the node id changed"
        }
        router_stop $rt
    }
}

start_server [list tags {"router external:skip"} overrides $aof_overrides] {
    set ::router_ids {0 r}
    r select 0
    test {Router: a missing operator user (claim, waker) stops the router at its start, naming it} {
        # ACL state is not in the AOF: a restarted server has only what its
        # aclfile brings back
        catch {r acl deluser vs-claim vs-waker-h1}
        set rt [router_start 0 {} {--claim-user vs-claim --waker-user vs-waker-h1}]
        set pid [lindex $rt 0]
        wait_for_condition 100 50 {
            [catch {exec ps -o stat= -p $pid} st] || [string match Z* $st]
        } else {
            fail "the router started without its operator users"
        }
        assert_match "*ACL user vs-claim is missing*refusing to start*" [exec cat [lindex $rt 1]]
        assert_equal {} [r get router-lock]
        r acl setuser vs-claim on >x
        r acl setuser vs-waker-h1 on >x
        set rt [router_start 0 {} {--claim-user vs-claim --waker-user vs-waker-h1}]
        wait_for_condition 100 50 {[string match "*started*" [exec cat [lindex $rt 1]]]} else {
            fail "the router did not start with its operator users"
        }
        router_stop $rt
        r acl deluser vs-claim vs-waker-h1
    }
}
