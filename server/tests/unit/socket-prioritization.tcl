# Copyright (c) Valkey Contributors
# All rights reserved.
# SPDX-License-Identifier: BSD-3-Clause

start_server {tags {"socket-prioritization"}} {
    test {Socket Prioritization: CLIENT LIST and CLIENT KILL QOS filter} {
        set c1 [valkey_client]
        $c1 client setname qostestclient

        # By default client is normal priority
        set res [r client list not-flags H name qostestclient]
        assert_match "*name=qostestclient*flags=N*" $res

        set res_high [r client list flags H name qostestclient]
        assert_equal "" $res_high

        # Test invalid flags argument
        assert_error "*Unknown flags*" {r client list flags invalid_flag}

        # Kill client by flags
        set killed [r client kill not-flags H name qostestclient]
        assert_equal 1 $killed
        assert_error "*I/O error*" {$c1 ping}
        catch {$c1 close}
    }
}

start_server {tags {"socket-prioritization external:skip"}} {
    set primary [srv 0 client]
    set primary_host [srv 0 host]
    set primary_port [srv 0 port]

    test "Priority-subnet client is served by the priority event loop" {
        $primary config set priority-subnets "127.0.0.0/8"
        set pc [valkey $primary_host $primary_port 0 $::tls]
        assert_match "*flags=*H*" [$primary client list flags H]
        for {set k 0} {$k < 100} {incr k} {
            $pc set "benchkey:$k" [string repeat "x" 128]
        }
        $pc close
        $primary config set priority-subnets ""
    }

    test {Dynamic configuration of priority-preemptive-poll-interval-us} {
        assert_equal [lindex [r config get priority-preemptive-poll-interval-us] 1] 2000
        r config set priority-preemptive-poll-interval-us 500
        assert_equal [lindex [r config get priority-preemptive-poll-interval-us] 1] 500
        r config set priority-preemptive-poll-interval-us 0
        assert_equal [lindex [r config get priority-preemptive-poll-interval-us] 1] 0
        assert_error "*argument must be between*" {r config set priority-preemptive-poll-interval-us -1}
        assert_error "*argument couldn't be parsed into an integer*" {r config set priority-preemptive-poll-interval-us invalid}
        r config set priority-preemptive-poll-interval-us 2000
        assert_equal [lindex [r config get priority-preemptive-poll-interval-us] 1] 2000
    }

    test {Socket Prioritization: INFO stats and debug QoS metrics} {
        set info_stats [$primary info stats]
        set info_debug [$primary info debug]

        assert_morethan [getInfoProperty $info_stats eventloop_priority_cycles] 0
        assert_morethan [getInfoProperty $info_stats eventloop_priority_duration_sum] 0
        assert_morethan [getInfoProperty $info_stats eventloop_priority_duration_cmd_sum] 0
        assert {[getInfoProperty $info_debug eventloop_priority_duration_max] >= 0}
        assert {[getInfoProperty $info_debug eventloop_priority_cmd_per_cycle_max] >= 0}

        # Reset stats and verify
        $primary config resetstat
        set info_stats_reset [$primary info stats]
        assert_equal [getInfoProperty $info_stats_reset eventloop_priority_cycles] 0
        assert_equal [getInfoProperty $info_stats_reset eventloop_priority_duration_sum] 0
        assert_equal [getInfoProperty $info_stats_reset eventloop_priority_duration_cmd_sum] 0
        assert_equal [getInfoProperty [$primary info debug] eventloop_priority_cmd_per_cycle_max] 0
    }
}
