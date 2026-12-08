tags {"rdb external:skip"} {

# Helper function to start a server and kill it, just to check the error
# logged.
set defaults {}
proc start_server_and_kill_it {overrides code} {
    upvar defaults defaults srv srv server_path server_path
    set config [concat $defaults $overrides]
    set srv [start_server [list overrides $config keep_persistence true]]
    uplevel 1 $code
    kill_server $srv
}

set server_path [tmpdir "server.rdb-encoding-test"]

# Copy RDB with different encodings in server path
exec cp tests/assets/encodings.rdb $server_path
exec cp tests/assets/encodings-rdb12.rdb $server_path
exec cp tests/assets/encodings-rdb75-unknown-types.rdb $server_path
exec cp tests/assets/encodings-rdb987.rdb $server_path
exec cp tests/assets/encodings-rdb987-unknown-types.rdb $server_path

set csv_dump {"0","compressible","string","aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
"0","number","string","10"
"0","string","string","Hello World"
}

start_server [list overrides [list "dir" $server_path "dbfilename" "encodings.rdb"]] {
  test "RDB encoding loading test" {
    r select 0
    csvdump r
  } $csv_dump
}

start_server_and_kill_it [list "dir" $server_path "dbfilename" "encodings-rdb987.rdb"] {
    test "RDB future version loading, strict version check" {
        wait_for_condition 50 100 {
            [string match {*Fatal error loading*} \
                 [exec tail -1 < [dict get $srv stdout]]]
        } else {
            fail "Server started even though RDB version is unsupported"
        }
    }
}

start_server [list overrides [list "dir" $server_path \
                                  "dbfilename" "encodings-rdb987.rdb" \
                                  "rdb-version-check" "relaxed"]] {
    test "RDB future version loading, relaxed version check" {
        r select 0
        csvdump r
    } $csv_dump
}

start_server_and_kill_it [list dir $server_path \
                              dbfilename "encodings-rdb987-unknown-types.rdb" \
                              rdb-version-check relaxed] {
    test "RDB future version loading with unknown types, relaxed version check" {
        wait_for_condition 50 100 {
            [string match {*Unknown type or opcode when loading DB. Unrecoverable error, aborting now.*} \
                 [exec tail -2 < [dict get $srv stdout]]]
        } else {
            fail "Server started even though RDB contains unknown types"
        }
    }
}

start_server [list overrides [list dir $server_path \
                                  dbfilename "encodings-rdb12.rdb" \
                                  rdb-version-check relaxed]] {
    test "RDB foreign version loading, relaxed version check" {
        r select 0
        assert_equal foo [r keys *]
        assert_equal bar [r get foo]
    }
}

start_server_and_kill_it [list dir $server_path \
                              dbfilename "encodings-rdb75-unknown-types.rdb" \
                              rdb-version-check relaxed] {
    test "RDB foreign version loading with unknown types, relaxed version check" {
        wait_for_condition 50 100 {
            [string match {*Can't handle foreign type or opcode 150 in RDB with version 75*} \
                 [exec tail -2 < [dict get $srv stdout]]]
        } else {
            fail "Server started even though RDB contains unknown types"
        }
    }
}

set server_path [tmpdir "server.rdb-startup-test"]

start_server [list overrides [list "dir" $server_path] keep_persistence true] {
    test {Server started empty with non-existing RDB file} {
        debug_digest
    } {0000000000000000000000000000000000000000}
    # Save an RDB file, needed for the next test.
    r save
}

start_server [list overrides [list "dir" $server_path] keep_persistence true] {
    test {Server started empty with empty RDB file} {
        debug_digest
    } {0000000000000000000000000000000000000000}
}

start_server [list overrides [list "dir" $server_path] keep_persistence true] {
    test {Test RDB stream encoding} {
        for {set j 0} {$j < 1000} {incr j} {
            if {rand() < 0.9} {
                r xadd stream * foo abc
            } else {
                r xadd stream * bar $j
            }
        }
        r xgroup create stream mygroup 0
        set records [r xreadgroup GROUP mygroup Alice COUNT 2 STREAMS stream >]
        r xdel stream [lindex [lindex [lindex [lindex $records 0] 1] 1] 0]
        r xack stream mygroup [lindex [lindex [lindex [lindex $records 0] 1] 0] 0]
        set digest [debug_digest]
        r debug reload
        set newdigest [debug_digest]
        assert {$digest eq $newdigest}
    }
    # delete the stream, maybe valgrind will find something
    r del stream
}

set dump_path [file join $server_path dump.rdb]

# Prepare custom umask test scenario
if {[catch {package require Tclx}]} {
    if {$::verbose} {
        puts "Skipping umask test. Package Tclx not installed."
    }
} else {
    # We have umask from the Tclx package.
    set old_umask [umask]
    set old_perm [expr {666 - $old_umask}]
    assert_equal [file attributes $dump_path -permissions] 00$old_perm

    if {$old_umask == 22} {
        set new_umask 2
    } else {
        set new_umask 22
    }
    set new_perm [expr {666 - $new_umask}]

    umask $new_umask
    start_server [list overrides [list "dir" $server_path] keep_persistence true] {
        test {Test nondefault umask applied} {
            r save
            # Use numeric comparison for compatibility with Tcl 8 and 9.
            assert_range [file attributes $dump_path -permissions] 00$new_perm 00$new_perm
        }
    }
    umask $old_umask
}

# Make the RDB file unreadable
file attributes $dump_path -permissions 0222

# Detect root account (it is able to read the file even with 002 perm)
set isroot 0
catch {
    open $dump_path
    set isroot 1
}

# Now make sure the server aborted with an error
if {!$isroot} {
    start_server_and_kill_it [list "dir" $server_path] {
        test {Server should not start if RDB file can't be open} {
            wait_for_condition 50 100 {
                [string match {*Fatal error loading*} \
                    [exec tail -1 < [dict get $srv stdout]]]
            } else {
                fail "Server started even if RDB was unreadable!"
            }
        }
    }
}

# Fix permissions of the RDB file.
file attributes $dump_path -permissions 0666

# Corrupt its CRC64 checksum.
set filesize [file size $dump_path]
set fd [open $dump_path r+]
fconfigure $fd -translation binary
seek $fd -8 end
puts -nonewline $fd "foobar00"; # Corrupt the checksum
close $fd

# Now make sure the server aborted with an error
start_server_and_kill_it [list "dir" $server_path] {
    test {Server should not start if RDB is corrupted} {
        wait_for_condition 50 100 {
            [string match {*CRC error*} \
                [exec tail -10 < [dict get $srv stdout]]]
        } else {
            fail "Server started even if RDB was corrupted!"
        }
    }
}

start_server {overrides {forkless-infrastructure-enabled yes save ""}} {
    foreach {policy bgsave_type} {require-fork fork prefer-forkless forkless} {
        test "Test FLUSHALL aborts bgsave $bgsave_type" {
            # 5000 keys with 1ms sleep per key should take 5 second
            r config set rdb-key-save-delay 1000
            populate 5000
            assert_lessthan 999 [s rdb_changes_since_last_save]
            r config set forkless-policy $policy
            r bgsave
            assert_equal [s rdb_bgsave_in_progress] 1
            
            # Verify we're testing the right save type while it's running
            assert_equal [s rdb_current_bgsave_type] $bgsave_type

            # Use this opportunity to also test the "bad arg" reply.
            assert_error {ERR*} {r flushall bad_arg}
            assert_equal [r ping] "PONG"
            
            r flushall
            # wait a second max (bgsave should take 5)
            wait_for_condition 50 100 {
                [s rdb_bgsave_in_progress] == 0
            } else {
                fail "bgsave not aborted"
            }
            # verify that bgsave failed, by checking that the change counter is still high
            assert_lessthan 999 [s rdb_changes_since_last_save]
            # make sure the server is still writable
            r set x xx
        }
    }

    foreach {policy bgsave_type} {require-fork fork prefer-forkless forkless} {
        test "bgsave $bgsave_type resets the change counter" {
            r config set rdb-key-save-delay 0
            r config set forkless-policy $policy
            r bgsave
            wait_for_condition 50 100 {
                [s rdb_bgsave_in_progress] == 0
            } else {
                fail "bgsave not done"
            }
            assert_equal [s rdb_changes_since_last_save] 0
            
            # Verify we tested the right save type
            assert_equal [s rdb_last_bgsave_type] $bgsave_type
        }
    }

    foreach {policy bgsave_type} {require-fork fork prefer-forkless forkless} {
        test "bgsave $bgsave_type metrics are correct after success" {
            set saves_before [s rdb_saves]
            populate 100 "" 16
            r config set forkless-policy $policy
            r bgsave
            waitForBgsave r
            assert {[s rdb_saves] == $saves_before + 1}
            assert {[s rdb_last_bgsave_time_sec] >= 0 && [s rdb_last_bgsave_time_sec] < 3600}
            assert_equal [s rdb_last_bgsave_status] "ok"
            assert_equal [s rdb_last_bgsave_type] $bgsave_type
            assert {[s rdb_bgsave_in_progress] == 0}
            assert {[s current_fork_perc] == 0}
            assert {[s current_save_keys_processed] == 0}
            assert {[s current_save_keys_total] == 0}
        }
    }

    foreach {policy bgsave_type} {require-fork fork prefer-forkless forkless} {
        test "bgsave $bgsave_type metrics are correct after failure" {
            set saves_before [s rdb_saves]
            populate 1000 "" 16
            r config set forkless-policy $policy
            r config set rdb-key-save-delay 10000000
            if {$bgsave_type eq "forkless"} {
                # Inject a failure to make the save fail: a directory whose name
                # collides with the RDB file makes the final rename fail. We
                # can't just kill -9 like fork-based bgsave since there is no
                # child process.
                set rdb_path [file join [lindex [r config get dir] 1] [lindex [r config get dbfilename] 1]]
                file delete -force $rdb_path
                file mkdir $rdb_path
            }
            r bgsave
            wait_for_condition 50 100 {
                [s rdb_bgsave_in_progress] == 1
            } else {
                fail "$bgsave_type bgsave didn't start"
            }
            if {$bgsave_type eq "fork"} {
                set pid [get_child_pid 0]
                catch {exec kill -9 $pid}
            }
            r config set rdb-key-save-delay 0
            waitForBgsave r
            assert {[s rdb_last_bgsave_time_sec] >= 0 && [s rdb_last_bgsave_time_sec] < 3600}
            assert_equal [s rdb_last_bgsave_status] "err"
            assert_equal [s rdb_last_bgsave_type] $bgsave_type
            assert {[s rdb_bgsave_in_progress] == 0}
            assert {[s current_fork_perc] == 0}
            assert {[s current_save_keys_processed] == 0}
            assert {[s current_save_keys_total] == 0}
            r config set rdb-key-save-delay 0
            if {$bgsave_type eq "forkless"} {
                # Remove the directory so later saves in this server can succeed.
                file delete [file join [lindex [r config get dir] 1] [lindex [r config get dbfilename] 1]]
            }
        }
    }

    foreach {policy bgsave_type} {require-fork fork prefer-forkless forkless} {
        test "bgsave cancel aborts $bgsave_type save" {
            # Generating RDB will take some 100 seconds
            r config set rdb-key-save-delay 1000000
            populate 100 "" 16

            r config set forkless-policy $policy
            r bgsave
            wait_for_condition 50 100 {
                [s rdb_bgsave_in_progress] == 1
            } else {
                fail "bgsave did not start in time"
            }
            
            # Verify we're testing the right save type
            assert_equal [s rdb_current_bgsave_type] $bgsave_type
            
            if {$bgsave_type ne "forkless"} {
                set fork_child_pid [get_child_pid 0]
            }
            
            assert {[r bgsave cancel] eq {Background saving cancelled}}
            
            if {$bgsave_type ne "forkless"} {
                set temp_rdb [file join [lindex [r config get dir] 1] temp-${fork_child_pid}.rdb]
                # Temp rdb must be deleted
                wait_for_condition 50 100 {
                    ![file exists $temp_rdb]
                } else {
                    fail "bgsave temp file was not deleted after cancel"
                }
            }

             # Make sure no save is running and that bgsave return an error
             wait_for_condition 50 100 {
                [s rdb_bgsave_in_progress] == 0
            } else {
                fail "bgsave is currently running"
            }
            assert_error "ERR Background saving is currently not in progress or scheduled" {r bgsave cancel}
        }
    }
}

start_server {overrides {forkless-infrastructure-enabled yes save ""}} {
    test "forkless bgsave contains expired keys from when save started" {
        
        # Set two keys that expire together
        r set k1 v1
        r set k2 v2
        set curr_time [clock seconds]
        r expireat k1 [expr {$curr_time + 2}]
        r expireat k2 [expr {$curr_time + 2}]
        
        # Start slow forkless save
        r config set rdb-key-save-delay 10000000
        r config set forkless-policy prefer-forkless
        r bgsave
        wait_for_condition 50 100 {
            [s rdb_bgsave_in_progress] == 1
        } else {
            fail "forkless bgsave did not start"
        }
        
        # Let both keys expire
        after 3000
        
        # Serialize k1 in the foreground by touching it
        r set k1 v11
        
        # Complete forkless save so k2 will be serialized in background
        r config set rdb-key-save-delay 0
        waitForBgsave r
        
        # Check both keys are in the RDB
        set rdb_path [file join [lindex [r config get dir] 1] [lindex [r config get dbfilename] 1]]
        set fd [open $rdb_path rb]
        set rdb_content [read $fd]
        close $fd
        assert {[string first "k1" $rdb_content] != -1}
        assert {[string first "k2" $rdb_content] != -1}
    } {} {needs:debug}
}

start_server {overrides {forkless-infrastructure-enabled yes save ""}} {
    # Regression tests for https://github.com/valkey-io/valkey/issues/4604 (item 3).
    #
    # During a forkless (consistent) bgsave, an early iterated key, removed from the main
    # dictionary, was not handled properly and resulted in a crash.  A single RENAME is enough to
    # reproduce.  These paths only exist for forkless (consistent) iteration; fork-mode bgsave is
    # unaffected, so the tests target forkless only.
    test "forkless save survives RENAME over an existing key" {
        r flushall
        r config set forkless-policy prefer-forkless
        r config set rdb-key-save-delay 0

        # Populate keys that are part of the snapshot.  The iterator has not yet reached them when
        # we mutate them mid-save, so they get expedited into early_iterate_entries.
        r debug populate 100000

        # Hold the forkless save open so the rename happens mid-iteration.
        r config set rdb-key-save-delay 10000
        r bgsave
        wait_for_condition 50 100 {
            [s rdb_bgsave_in_progress] == 1
        } else {
            fail "forkless bgsave did not start"
        }

        # RENAME an existing snapshot key over another existing snapshot key: at the dbEntry level
        # delete(dst) + delete(src) + add(new).
        set before [r get key:1]
        r rename key:1 key:2
        assert_equal [r get key:2] $before
        assert_equal [r exists key:1] 0

        # Server must still be alive and the save must complete cleanly.
        r config set rdb-key-save-delay 0
        waitForBgsave r
        assert_equal [r ping] "PONG"
    } {} {needs:debug}

}

start_server {overrides {forkless-infrastructure-enabled yes save ""}} {
    test "FLUSHDB during single-db forkless bgsave aborts the save without failing it" {
        
        # Populate database with complex dataset
        createComplexDataset r 1000
        
        # Get initial key count
        set initial_keys [r dbsize]
        assert {$initial_keys > 0}
        
        # Start forkless save with very slow save (high delay per key)
        r config set rdb-key-save-delay 100000
        r config set forkless-policy prefer-forkless
        r bgsave
        wait_for_condition 50 100 {
            [s rdb_bgsave_in_progress] == 1
        } else {
            fail "forkless bgsave did not start"
        }
        
        r flushdb
        assert_equal [r dbsize] 0
        
        # Speed up and wait for save to abort
        # Note: Cancellation needs to be processed by background thread
        r config set rdb-key-save-delay 0
        wait_for_condition 50 100 {
            [s rdb_bgsave_in_progress] == 0
        } else {
            fail "forkless bgsave did not abort"
        }
        
        # A flush aborts the save the way FLUSHALL aborts a fork save: it is not
        # a failure, so writes stay allowed.
        assert {[s rdb_last_bgsave_status] ne "err"}
        r set k v
        assert_equal [r get k] v
    } {} {needs:debug}
}

start_server {overrides {forkless-infrastructure-enabled yes save ""}} {
    test "FLUSHDB during multi-db forkless bgsave aborts the save without failing it" {
        
        # Populate multiple databases
        for {set i 0} {$i < 1000} {incr i} {
            r set key$i val$i
        }
        r select 1
        for {set i 0} {$i < 1000} {incr i} {
            r set key$i val$i
        }
        r select 0
        
        # Start slow forkless save
        r config set rdb-key-save-delay 100000
        r config set forkless-policy prefer-forkless
        r bgsave
        wait_for_condition 50 100 {
            [s rdb_bgsave_in_progress] == 1
        } else {
            fail "forkless bgsave did not start"
        }
        
        # Give forkless save time to start iterating
        after 100
        
        # FLUSHDB on db 1 while save is running - this should terminate the save
        r select 1
        r flushdb
        assert_equal [r dbsize] 0
        r select 0
        
        # Resume save speed and wait for save to abort
        r config set rdb-key-save-delay 0
        wait_for_condition 50 100 {
            [s rdb_bgsave_in_progress] == 0
        } else {
            fail "forkless bgsave did not abort"
        }
        
        # A flush aborts the save; it is not a failure, so writes stay allowed.
        assert {[s rdb_last_bgsave_status] ne "err"}
        r set k v
        assert_equal [r get k] v
    } {} {needs:debug}
}

start_server {overrides {forkless-infrastructure-enabled yes save ""}} {
    test "multiple databases modifications during forkless bgsave" {
        
        # Populate 5 databases with all data types
        for {set db 0} {$db < 5} {incr db} {
            r select $db
            createComplexDatasetForVerification r 20 "db${db}_"
        }
        r select 0
        
        # Start slow forkless save
        r config set rdb-key-save-delay 10000
        r config set forkless-policy prefer-forkless
        r bgsave
        wait_for_condition 50 100 {
            [s rdb_bgsave_in_progress] == 1
        } else {
            fail "forkless bgsave did not start"
        }
        
        # Modify keys in all databases while save is running
        for {set db 0} {$db < 5} {incr db} {
            r select $db
            for {set i 0} {$i < 20} {incr i} {
                r set db${db}_before_$i "value_before_${i}value_after_$i"
                r set db${db}_int_$i [expr {43 + $i}]
                r set db${db}_after_$i "VALUE_AFTER_$i"
                r xadd db${db}_stream_$i "*" "D1" "V2"
                r xreadgroup GROUP db${db}_group_$i consumer_after_$i COUNT 1 STREAMS db${db}_stream_$i >
            }
        }
        r select 0
        
        # Verify modifications happened in live database
        assert {[s rdb_changes_since_last_save] > 0}
        for {set db 0} {$db < 5} {incr db} {
            r select $db
            for {set i 0} {$i < 20} {incr i} {
                assert_equal [r get db${db}_before_$i] "value_before_${i}value_after_$i"
            }
        }
        r select 0
        
        # Speed up and complete save
        r config set rdb-key-save-delay 0
        waitForBgsave r
        
        # Verify save completed successfully
        assert_equal [s rdb_last_bgsave_status] ok
        
        # Reload from RDB and verify ORIGINAL values are preserved
        # (consistent snapshot should capture state at start of save)
        catch {r debug reload nosave}
        for {set db 0} {$db < 5} {incr db} {
            r select $db
            for {set i 0} {$i < 20} {incr i} {
                # Strings: original value, not appended
                assert_equal [r get db${db}_before_$i] "value_before_$i"
                # Ints: original value, not incremented
                assert_equal [r get db${db}_int_$i] [expr {42 + $i}]
                # New keys should not exist
                assert_equal [r exists db${db}_after_$i] 0
                # Streams: original entry, nothing delivered to the group
                assert_equal [r xlen db${db}_stream_$i] 1
                assert_equal [lindex [r xpending db${db}_stream_$i db${db}_group_$i] 0] 0
            }
        }
    } {} {needs:debug}
}

start_server {overrides {forkless-infrastructure-enabled yes save ""}} {
    test "modify new keys during forkless bgsave" {
        
        # Populate database with all data types
        createComplexDatasetForVerification r 200
        set original_keys [r dbsize]
        
        # Start forkless save with very slow save (high delay per key)
        r config set rdb-key-save-delay 10000
        r config set forkless-policy prefer-forkless
        r bgsave
        wait_for_condition 50 100 {
            [s rdb_bgsave_in_progress] == 1
        } else {
            fail "forkless bgsave did not start"
        }
        
        # Create new keys of all data types while save is running
        for {set i 0} {$i < 100} {incr i} {
            r set after_$i "value_after_$i"
            r set after_i_$i 42
            r set after_bits_$i "\x0f"
            r xadd after_stream_$i "*" "D1" "V2"
            r xgroup create after_stream_$i after_group_$i 0
        }
        
        # Verify new keys were created (4 keys per iteration × 100 iterations)
        set expected_keys [expr {$original_keys + 100 * 4}]
        assert_equal [r dbsize] $expected_keys
        assert_equal [s rdb_bgsave_in_progress] 1
        
        # Speed up and complete save
        r config set rdb-key-save-delay 0
        waitForBgsave r
        
        # Verify save completed successfully
        assert_equal [s rdb_last_bgsave_status] ok
        
        # Reload and verify ONLY original keys exist (new keys should NOT be in snapshot)
        catch {r debug reload nosave}
        assert_equal [r dbsize] $original_keys
        
        # Verify all original data types preserved
        for {set i 0} {$i < 200} {incr i} {
            assert_equal [r get before_$i] "value_before_$i"
            assert_equal [r get int_$i] [expr {42 + $i}]
        }
        
        # Verify new keys do NOT exist in snapshot
        for {set i 0} {$i < 100} {incr i} {
            assert_equal [r exists after_$i] 0
            assert_equal [r exists after_i_$i] 0
            assert_equal [r exists after_bits_$i] 0
            assert_equal [r exists after_stream_$i] 0
        }
    } {} {needs:debug}
}

start_server {overrides {forkless-infrastructure-enabled yes save ""}} {
    test "SWAPDB during forkless bgsave" {
        
        # Populate 5 databases with all data types
        for {set db 0} {$db < 5} {incr db} {
            r select $db
            createComplexDatasetForVerification r 20 "db${db}_"
        }
        r select 0
        
        # Start slow forkless save
        r config set rdb-key-save-delay 10000
        r config set forkless-policy prefer-forkless
        r bgsave
        wait_for_condition 50 100 {
            [s rdb_bgsave_in_progress] == 1
        } else {
            fail "forkless bgsave did not start"
        }
        
        # Keep swapping databases while save is running
        set perm [list 0 1 2 3 4]
        set swaps 0
        while {[s rdb_bgsave_in_progress] == 1 && $swaps < 200} {
            incr swaps
            # Shuffle permutation
            for {set i 4} {$i > 0} {incr i -1} {
                set j [expr {int(rand() * ($i + 1))}]
                set temp [lindex $perm $i]
                lset perm $i [lindex $perm $j]
                lset perm $j $temp
            }
            # Swap each database with its permuted target
            for {set db 0} {$db < 5} {incr db} {
                r swapdb $db [lindex $perm $db]
            }
        }
        
        # Speed up save and wait for completion
        r config set rdb-key-save-delay 0
        waitForBgsave r
        assert {$swaps > 100}
        
        # Verify save completed successfully
        assert_equal [s rdb_last_bgsave_status] ok
        
        # Reload from RDB and verify keys are in ORIGINAL databases
        # (SWAPDB is ignored for consistent snapshots)
        r select 0
        catch {r debug reload nosave}
        for {set db 0} {$db < 5} {incr db} {
            r select $db
            for {set i 0} {$i < 20} {incr i} {
                assert_equal [r get db${db}_before_$i] "value_before_$i"
                assert_equal [r get db${db}_int_$i] [expr {42 + $i}]
            }
        }
    } {} {needs:debug}
}

start_server {overrides {forkless-infrastructure-enabled yes save ""}} {
    test "delete all keys after SWAPDB during forkless bgsave" {
        
        # Populate 5 databases with all data types
        for {set db 0} {$db < 5} {incr db} {
            r select $db
            createComplexDatasetForVerification r 20 "db${db}_"
        }
        r select 0
        
        # Start slow forkless save
        r config set rdb-key-save-delay 10000
        r config set forkless-policy prefer-forkless
        r bgsave
        wait_for_condition 50 100 {
            [s rdb_bgsave_in_progress] == 1
        } else {
            fail "forkless bgsave did not start"
        }
        
        # Swap databases with fixed permutation [2, 3, 4, 0, 1]
        set perm [list 2 3 4 0 1]
        for {set db 0} {$db < 5} {incr db} {
            r swapdb $db [lindex $perm $db]
        }
        
        # Delete all keys in all databases
        for {set db 4} {$db >= 0} {incr db -1} {
            r select $db
            set keys [r keys *]
            foreach key $keys {
                r del $key
            }
            assert_equal [r dbsize] 0
        }
        
        # Speed up and complete save
        r config set rdb-key-save-delay 0
        waitForBgsave r
        
        # Reload from RDB and verify ORIGINAL keys still exist
        # Consistent snapshot should preserve state before SWAPDB and deletions
        r select 0
        catch {r debug reload nosave}
        for {set db 0} {$db < 5} {incr db} {
            r select $db
            for {set i 0} {$i < 20} {incr i} {
                assert_equal [r get db${db}_before_$i] "value_before_$i"
                assert_equal [r get db${db}_int_$i] [expr {42 + $i}]
            }
        }
    } {} {needs:debug}
}

foreach repl {REPL_ALL REPL_AOF REPL_NONE} {
    # A fresh server per case keeps the iterator's adaptive queue small, so
    # the iterator is still in db0 when the swap runs.
    start_server {overrides {forkless-infrastructure-enabled yes save ""}} {
    }
}

start_server {overrides {forkless-infrastructure-enabled yes save ""}} {
    test "deleting keys during forkless bgsave" {
        
        # Populate database with all data types
        createComplexDatasetForVerification r 20
        set keys [r keys *]

        # Add filler keys that are never deleted, so the save still has
        # work left after every key above has been deleted (and therefore
        # already serialized).
        createComplexDatasetForVerification r 200 "filler_"
        set filler_count [expr {[r dbsize] - [llength $keys]}]
        
        # Start forkless save with very slow save (high delay per key)
        r config set rdb-key-save-delay 10000
        r config set forkless-policy prefer-forkless
        r bgsave
        wait_for_condition 50 100 {
            [s rdb_bgsave_in_progress] == 1
        } else {
            fail "forkless bgsave did not start"
        }
        
        # Delete all non-filler keys
        foreach key $keys {
            r del $key
        }
        
        # Verify all non-filler keys deleted and save still in progress
        assert_equal [r dbsize] $filler_count
        assert_equal [s rdb_bgsave_in_progress] 1
        
        # Speed up and complete save
        r config set rdb-key-save-delay 0
        waitForBgsave r
        
        # Reload from RDB and verify ORIGINAL keys still exist
        catch {r debug reload nosave}
        assert_equal [r dbsize] [expr {[llength $keys] + $filler_count}]
        foreach {prefix count} {"" 20 "filler_" 200} {
            for {set i 0} {$i < $count} {incr i} {
                assert_equal [r get ${prefix}before_$i] "value_before_$i"
                assert_equal [r get ${prefix}int_$i] [expr {42 + $i}]
            }
        }
    } {} {needs:debug}
}

start_server {overrides {forkless-infrastructure-enabled yes save ""}} {
    test "blocking commands during forkless bgsave" {
        
        # Create initial dataset with 100 keys
        createComplexDatasetForVerification r 100
        # Make the groups of the streams used below have no undelivered entries
        r xgroup setid stream_2 group_2 $
        r xgroup setid stream_33 group_33 $

        # Start blocking commands BEFORE save starts: XREAD on nonexistent
        # keys and XREADGROUP on existing streams with no new entries.
        set rd1 [valkey_deferring_client]
        set rd2 [valkey_deferring_client]
        set rd3 [valkey_deferring_client]
        set rd4 [valkey_deferring_client]
        $rd1 xread block 0 streams new1 $
        $rd2 xread block 0 streams new2 new3 $ $
        $rd3 xreadgroup group group_2 c1 block 0 streams stream_2 >
        # Never set off: stays blocked until closed
        $rd4 xread block 0 streams new4 $
        wait_for_blocked_clients_count 4

        # Start save with slow speed
        r config set rdb-key-save-delay 100000
        r config set forkless-policy prefer-forkless
        r bgsave
        
        wait_for_condition 50 100 {
            [s rdb_bgsave_in_progress] == 1
        } else {
            fail "bgsave didn't start"
        }
        
        # Start more blocking commands during save
        set rd5 [valkey_deferring_client]
        set rd6 [valkey_deferring_client]
        $rd5 xreadgroup group group_33 c1 block 0 streams stream_33 >
        # Never set off: stays blocked until closed
        $rd6 xread block 0 streams new5 $
        wait_for_blocked_clients_count 6

        # Set off the waiters on new and existing keys
        r xadd new1 * f v1
        r xadd new3 * f v3
        r xadd stream_2 * D2 V2
        r xadd stream_33 * D33 V33

        assert_equal [s rdb_bgsave_in_progress] 1
        
        # Resume save at normal speed
        r config set rdb-key-save-delay 0
        waitForBgsave r
        
        # Read responses of the clients that were set off
        assert_equal new1 [lindex [$rd1 read] 0 0]
        assert_equal new3 [lindex [$rd2 read] 0 0]
        assert_equal {D2 V2} [lindex [$rd3 read] 0 1 0 1]
        assert_equal {D33 V33} [lindex [$rd5 read] 0 1 0 1]

        # Close deferred clients (those that didn't complete will be force-closed)
        foreach rd [list $rd1 $rd2 $rd3 $rd4 $rd5 $rd6] {
            $rd close
        }

        # Verify snapshot contains original keys (blocking commands should not affect snapshot)
        catch {r debug reload nosave}
        
        # All original data types should be preserved in snapshot
        for {set i 0} {$i < 100} {incr i} {
            assert_equal [r get before_$i] "value_before_$i"
            assert_equal [r get int_$i] [expr {42 + $i}]
            assert_equal [r xlen stream_$i] 1
        }
        assert_equal [r xpending stream_2 group_2] {0 {} {} {}}
        assert_equal [r xpending stream_33 group_33] {0 {} {} {}}
        
        # New keys created during save should NOT be in snapshot
        foreach k {new1 new2 new3 new4 new5} {
            assert_equal [r exists $k] 0
        }
    } {} {needs:debug}
}

start_server {overrides {forkless-infrastructure-enabled yes save ""}} {
    test "TTL expiration during forkless bgsave" {
        
        # Create initial dataset with 100 keys
        set num_keys 100
        set create_start [clock milliseconds]
        createComplexDatasetForVerification r $num_keys
        set create_ms [expr {[clock milliseconds] - $create_start}]

        # Spread the deadlines 100 ms apart, starting a second after
        # deadline_base, so that expirations keep landing throughout the save
        # below and go on past its end. The deadlines are absolute so that the
        # length of the loop, which issues num_keys * 4 round trips, cannot
        # shift them. The budget for that loop is measured from the dataset
        # creation above, which issues a comparable number of round trips, so
        # that a slow runner gets a proportionally longer one instead of a
        # figure that only holds on a fast one.
        set deadline_base [expr {[clock milliseconds] + ($create_ms > 1500 ? $create_ms * 2 : 3000)}]
        for {set i 0} {$i < $num_keys} {incr i} {
            foreach prefix {before int bits stream} {
                r pexpireat ${prefix}_${i} [expr {$deadline_base + 1000 + $i * 100}]
            }
        }
        # Had the loop overrun the budget, the earliest keys would have been
        # dropped before the save even started instead of expiring during it, and
        # the checks below would pass without testing anything. Fail loudly
        # rather than silently.
        assert {[clock milliseconds] < $deadline_base}

        # Start the save just before the first deadline, so that the stretch of
        # save that has to be held open below is a fixed ~4 s no matter how long
        # the loop above took. Starting it as soon as the loop ends would make
        # that stretch grow with the budget, and it would then have to outlast
        # the injected save duration, which does not grow with it.
        while {[clock milliseconds] < $deadline_base - 1000} {
            after 50
        }

        # Hold the save open across the first part of the deadline spread, so
        # that the iterator is walking the keyspace while keys expire under it.
        # num_keys * 4 keys at 30 ms each would take about 12 seconds, well
        # over that stretch; the delay is cleared once the window is covered.
        r config set rdb-key-save-delay 30000
        r config set forkless-policy prefer-forkless
        set expired_before [s expired_keys]

        # Nothing has expired yet: the earliest deadline is still 2 s out. This
        # is the positive-side check for the early key groups, whose deadlines
        # fall inside the save window and which are therefore already gone by
        # the time the post-reload verification below runs.
        assert_equal [expr {$num_keys * 4}] [r dbsize]
        r bgsave
        wait_for_condition 50 100 {
            [s rdb_bgsave_in_progress] == 1
        } else {
            fail "forkless bgsave did not start"
        }

        # The save has to be open before the first key expires, or the keys below
        # expire with no save running and the window proves nothing.
        assert {[clock milliseconds] < $deadline_base + 1000}

        # Keep the save in progress until the earliest deadlines have lapsed.
        while {[clock milliseconds] < $deadline_base + 3000} {
            assert_equal 1 [s rdb_bgsave_in_progress]
            after 100
        }

        # These two assertions are what make this test cover expiration during
        # the save: keys went away while the snapshot was still open. Without
        # them the save could complete before any deadline and only the reload
        # path would be exercised.
        assert_equal 1 [s rdb_bgsave_in_progress]
        assert {[s expired_keys] > $expired_before}

        # Let the save finish. Keys whose deadline falls after this still expire
        # once the snapshot is done, so both sides of the save are covered.
        r config set rdb-key-save-delay 0
        waitForBgsave r
        
        # Reload from RDB
        catch {r debug reload nosave}
        
        # Check keycount is reasonable
        set keycount [r dbsize]
        assert {$keycount <= $num_keys * 4}
        
        # Verify keys based on elapsed time
        set verified [list]
        for {set i 0} {$i < $num_keys} {incr i} {
            lappend verified $i
        }
        
        while {[llength $verified] > 0} {
            foreach i $verified {
                # Re-read the clock per key: one pass issues up to num_keys * 4 round
                # trips, so a single reading taken before the pass goes stale.
                set now [clock milliseconds]
                set deadline [expr {$deadline_base + 1000 + $i * 100}]

                # If not yet expired, verify all data types exist
                if {$now < $deadline - 1000} {
                    assert_equal [r exists before_${i}] 1
                    assert_equal [r exists int_${i}] 1
                    assert_equal [r exists bits_${i}] 1
                    assert_equal [r exists stream_${i}] 1
                }
                
                # If expired for more than a second, verify all data types are gone
                if {$now > $deadline + 1000} {
                    assert_equal [r exists before_${i}] 0
                    assert_equal [r exists int_${i}] 0
                    assert_equal [r exists bits_${i}] 0
                    assert_equal [r exists stream_${i}] 0
                    set verified [lsearch -all -inline -not -exact $verified $i]
                }
            }
            
            after 100
        }
    } {} {needs:debug}
}

start_server {overrides {forkless-infrastructure-enabled yes save ""}} {
    test "evictions during forkless bgsave" {
        
        # Create initial dataset
        createComplexDatasetForVerification r 1000
        
        # Start save with stopped speed
        r config set rdb-key-save-delay 10000
        r config set forkless-policy prefer-forkless
        r bgsave
        
        wait_for_condition 50 100 {
            [s rdb_bgsave_in_progress] == 1
        } else {
            fail "bgsave didn't start"
        }
        
        # Trigger evictions by setting maxmemory below current usage
        set current_memory [s used_memory]
        set target_memory [expr {$current_memory * 3 / 4}]
        r config set maxmemory $target_memory
        r config set maxmemory-policy allkeys-lru
        
        # Generate evictions by adding new data
        r set foo bar
        
        # Verify evictions occurred
        set evicted_keys [s evicted_keys]
        assert {$evicted_keys > 0}
        assert_equal [s rdb_bgsave_in_progress] 1
        
        # Resume save at normal speed
        r config set rdb-key-save-delay 0
        waitForBgsave r
        
        # Lift the memory cap before verifying. It was derived from a reading taken
        # while the save was running, and the reload brings the whole dataset back; on
        # allocators with higher per-allocation overhead the restored dataset alone
        # exceeds the cap, and allkeys-lru evicts the keys we are about to read.
        r config set maxmemory 0

        # Verify snapshot contains original keys
        catch {r debug reload nosave}
        for {set i 0} {$i < 1000} {incr i} {
            assert_equal [r get before_$i] "value_before_$i"
            assert_equal [r get int_$i] [expr {42 + $i}]
        }
    } {} {needs:debug}
}

start_server {overrides {forkless-infrastructure-enabled yes save ""}} {
    test "comprehensive modifications on all data types during forkless bgsave" {
        
        # Create initial dataset with 1000 keys
        createComplexDatasetForVerification r 1000
        
        # Start save with slow speed to keep it running during modifications
        r config set rdb-key-save-delay 1000
        r config set forkless-policy prefer-forkless
        r bgsave        
        wait_for_condition 50 100 {
            [s rdb_bgsave_in_progress] == 1
        } else {
            fail "bgsave didn't start"
        }
        
        # Overwrite keys during save - all data types.
        set rd [valkey_deferring_client]
        set outstanding 0
        set saw_save_in_progress 0
        for {set i 0} {$i < 1000} {incr i} {
            $rd set before_$i "value_before_${i}value_after_$i"
            $rd set int_$i [expr {43 + $i}]
            $rd set after_$i "VALUE_AFTER_$i"
            $rd xadd stream_$i "*" D1 V2
            $rd xreadgroup GROUP group_$i consumer_after_$i COUNT 1 STREAMS stream_$i >
            # There is a chance that our client is blocked but we don't know it, because
            # as a deferring client we never read replies.  If we are blocked we would
            # keep sending commands forever, which accumulate on the server side and can
            # overflow the buffers.  So stop periodically and consume replies - that is
            # the mechanism that waits until we are unblocked.
            incr outstanding 5
            if {$outstanding >= 320} {
                for {set j 0} {$j < $outstanding} {incr j} { $rd read }
                set outstanding 0
                if {[s rdb_bgsave_in_progress] == 1} { set saw_save_in_progress 1 }
            }
        }
        
        # Verify changes happened while the save was running
        assert {[s rdb_changes_since_last_save] > 0}
        assert_equal $saw_save_in_progress 1
        
        # Speed up save and wait for completion
        r config set rdb-key-save-delay 0
        waitForBgsave r
        $rd close
        
        # Verify snapshot contains original keys
        catch {r debug reload nosave}
        for {set i 0} {$i < 1000} {incr i} {
            assert_equal [r get before_$i] "value_before_$i"
            assert_equal [r get int_$i] [expr {42 + $i}]
            assert_equal [r xlen stream_$i] 1
            assert_equal [lindex [r xpending stream_$i group_$i] 0] 0
        }
    } {} {needs:debug}
}

start_server {overrides {forkless-infrastructure-enabled yes save ""}} {
    test "transactions during forkless bgsave" {
        
        # Populate 5 databases
        for {set db 0} {$db < 5} {incr db} {
            r select $db
            createComplexDatasetForVerification r 100
        }
        r select 0
        
        # Prepare transactions before save starts
        set rd0 [valkey_deferring_client]
        set rd1 [valkey_deferring_client]
        
        $rd0 select 0
        $rd0 multi
        $rd0 set int_1 bad
        $rd0 set int_2 bad
        
        $rd1 select 1
        $rd1 multi
        $rd1 set int_1 bad
        $rd1 set int_2 bad1
        $rd1 xadd stream_3 * bad1 bad1
        $rd1 set newkey bad1
        
        # Start save with slow speed
        r config set rdb-key-save-delay 10000
        r config set forkless-policy prefer-forkless
        r bgsave
        
        wait_for_condition 50 100 {
            [s rdb_bgsave_in_progress] == 1
        } else {
            fail "bgsave didn't start"
        }
        
        # Start more transactions during save
        set rd4 [valkey_deferring_client]
        set rd3 [valkey_deferring_client]
        
        $rd4 select 4
        $rd4 multi
        $rd4 set newkey bad1
        $rd4 set another_newkey bad55
        $rd4 xadd newstream * D1 V2
        
        $rd3 select 3
        $rd3 multi
        $rd3 set aftersave bad1
        $rd3 xadd another_newstream * D1 V3
        
        assert_equal [s rdb_bgsave_in_progress] 1
        
        # Execute first 3 transactions
        $rd0 exec
        $rd1 exec
        $rd4 exec
        
        # Read all responses: select, multi, queued commands, exec
        # rd0: select(OK) multi(OK) set(QUEUED) set(QUEUED) exec(result)
        for {set i 0} {$i < 5} {incr i} { $rd0 read }
        # rd1: select(OK) multi(OK) set(QUEUED) set(QUEUED) xadd(QUEUED) set(QUEUED) exec(result)
        for {set i 0} {$i < 7} {incr i} { $rd1 read }
        # rd4: select(OK) multi(OK) set(QUEUED) set(QUEUED) xadd(QUEUED) exec(result)
        for {set i 0} {$i < 6} {incr i} { $rd4 read }
        
        # Verify transactions executed
        r select 0
        assert_equal [r get int_1] "bad"
        r select 1
        assert_equal [r get int_2] "bad1"
        assert_equal [r xlen stream_3] 2
        r select 4
        assert_equal [r get newkey] "bad1"
        r select 3
        assert_equal [r exists aftersave] 0
        r select 4
        assert_equal [r xlen newstream] 1
        r select 3
        assert_equal [r xlen another_newstream] 0
        
        assert_equal [s rdb_bgsave_in_progress] 1
        
        # Resume save at normal speed
        r config set rdb-key-save-delay 0
        waitForBgsave r
        
        # Execute last transaction after save completes
        r select 3
        assert_equal [r exists aftersave] 0
        $rd3 exec
        # consume rd3 replies: select(OK) multi(OK) set(QUEUED) xadd(QUEUED) exec(result)
        for {set i 0} {$i < 5} {incr i} { $rd3 read }
        assert_equal [r get aftersave] "bad1"
        assert_equal [r xlen another_newstream] 1
        
        # Close deferred clients
        $rd0 close
        $rd1 close
        $rd3 close
        $rd4 close
        
        # Verify snapshot contains original keys
        catch {r debug reload nosave}
        
        # Original keys should be preserved in all databases
        r select 0
        assert_equal [r get before_0] "value_before_0"
        assert_equal [r get int_1] "43"
        r select 1
        assert_equal [r get int_2] "44"
        assert_equal [r xlen stream_3] 1
        r select 4
        assert_equal [r exists newkey] 0
        assert_equal [r exists another_newkey] 0
        assert_equal [r exists newstream] 0
        r select 3
        assert_equal [r exists aftersave] 0
        assert_equal [r exists another_newstream] 0
    } {} {needs:debug}
}

start_server {overrides {forkless-infrastructure-enabled yes save ""}} {
    foreach {first_policy first_type} {require-fork fork prefer-forkless forkless} {
        foreach {second_policy second_type} {require-fork fork prefer-forkless forkless} {
            test "$first_type bgsave blocks $second_type bgsave" {
                r config set rdb-key-save-delay 1000000
                populate 100 "" 16

                r config set forkless-policy $first_policy
                r bgsave
                wait_for_condition 50 100 {
                    [s rdb_bgsave_in_progress] == 1
                } else {
                    fail "$first_type bgsave did not start"
                }
                assert_equal [s rdb_current_bgsave_type] $first_type

                r config set forkless-policy $second_policy
                assert_error "ERR Background save already in progress" {r bgsave}

                r bgsave cancel
                r config set rdb-key-save-delay 0
                waitForBgsave r
            }
        }
    }
}

test {client freed during loading} {
    start_server [list overrides [list key-load-delay 50 loading-process-events-interval-bytes 1024 rdbcompression no save "900 1"]] {
        # create a big rdb that will take long to load. it is important
        # for keys to be big since the server processes events only once in 2mb.
        # 100mb of rdb, 100k keys will load in more than 5 seconds
        r debug populate 100000 key 1000

        restart_server 0 false false

        # make sure it's still loading
        assert_equal [s loading] 1

        # connect and disconnect 5 clients
        set clients {}
        for {set j 0} {$j < 5} {incr j} {
            lappend clients [valkey_deferring_client]
        }
        foreach rd $clients {
            $rd debug log bla
        }
        foreach rd $clients {
            $rd read
        }
        foreach rd $clients {
            $rd close
        }

        # make sure the server freed the clients
        wait_for_condition 100 100 {
            [s connected_clients] < 3
        } else {
            fail "clients didn't disconnect"
        }

        # make sure it's still loading
        assert_equal [s loading] 1

        # no need to keep waiting for loading to complete
        exec kill [srv 0 pid]
    }
}

start_server {} {
    test {Test RDB load info} {
        r debug populate 1000
        r save
        assert {[r lastsave] <= [clock seconds]}
        restart_server 0 true false
        wait_done_loading r
        assert {[s rdb_last_load_keys_expired] == 0}
        assert {[s rdb_last_load_keys_loaded] == 1000}

        r debug set-active-expire 0
        for {set j 0} {$j < 1024} {incr j} {
            r select [expr $j%16]
            r set $j somevalue px 10
        }
        after 20

        r save
        restart_server 0 true false
        wait_done_loading r
        assert {[s rdb_last_load_keys_expired] == 1024}
        assert {[s rdb_last_load_keys_loaded] == 1000}
    }
}

# Our COW metrics (Private_Dirty) work only on Linux
set system_name [string tolower [exec uname -s]]
set page_size [exec getconf PAGESIZE]
if {$system_name eq {linux} && $page_size == 4096} {

start_server {overrides {save ""}} {
    test {Test child sending info} {
        # make sure that rdb_last_cow_size and current_cow_size are zero (the test using new server),
        # so that the comparisons during the test will be valid
        assert {[s current_cow_size] == 0}
        assert {[s current_save_keys_processed] == 0}
        assert {[s current_save_keys_total] == 0}

        assert {[s rdb_last_cow_size] == 0}

        # using a 200us delay, the bgsave is empirically taking about 10 seconds.
        # we need it to take more than some 5 seconds, since the server only report COW once a second.
        r config set rdb-key-save-delay 200
        r config set loglevel debug

        # populate the db with 10k keys of 512B each (since we want to measure the COW size by
        # changing some keys and read the reported COW size, we are using small key size to prevent from
        # the "dismiss mechanism" free memory and reduce the COW size)
        set rd [valkey_deferring_client 0]
        set size 500 ;# aim for the 512 bin (sds overhead)
        set cmd_count 10000
        set AAA [string repeat A $size]
        for {set k 0} {$k < $cmd_count} {incr k} {
            $rd set key$k $AAA
        }
        for {set k 0} {$k < $cmd_count} {incr k} {
            assert_equal OK [$rd read]
        }
        $rd close

        # start background rdb save
        r bgsave

        set current_save_keys_total [s current_save_keys_total]
        if {$::verbose} {
            puts "Keys before bgsave start: $current_save_keys_total"
        }

        # on each iteration, we will write some key to the server to trigger copy-on-write, and
        # wait to see that it reflected in INFO.
        set iteration 1
        set key_idx 0
        while 1 {
            # take samples before writing new data to the server
            set cow_size [s current_cow_size]
            if {$::verbose} {
                puts "COW info before copy-on-write: $cow_size"
            }

            set keys_processed [s current_save_keys_processed]
            if {$::verbose} {
                puts "current_save_keys_processed info : $keys_processed"
            }

            # trigger copy-on-write
            set modified_keys 16
            set BBB [string repeat B $size]
            for {set k 0} {$k < $modified_keys} {incr k} {
                r set key$key_idx $BBB
                incr key_idx 1
            }

            # changing 16 keys (512B each) will create at least 8192 COW (2 pages), but we don't want the test
            # to be too strict, so we check for a change of at least 4096 bytes
            set exp_cow [expr $cow_size + 4096]
            # wait to see that current_cow_size value updated (as long as the child is in progress)
            wait_for_condition 80 100 {
                [s rdb_bgsave_in_progress] == 0 ||
                [s current_cow_size] >= $exp_cow &&
                [s current_save_keys_processed] > $keys_processed &&
                [s current_fork_perc] > 0
            } else {
                if {$::verbose} {
                    puts "COW info on fail: [s current_cow_size]"
                    puts [exec tail -n 100 < [srv 0 stdout]]
                }
                fail "COW info wasn't reported"
            }

            # assert that $keys_processed is not greater than total keys.
            assert_morethan_equal $current_save_keys_total $keys_processed

            # for no accurate, stop after 2 iterations
            if {!$::accurate && $iteration == 2} {
                break
            }

            # stop iterating if the bgsave completed
            if { [s rdb_bgsave_in_progress] == 0 } {
                break
            }

            incr iteration 1
        }

        # make sure we saw report of current_cow_size
        if {$iteration < 2 && $::verbose} {
            puts [exec tail -n 100 < [srv 0 stdout]]
        }
        assert_morethan_equal $iteration 2

        # if bgsave completed, check that rdb_last_cow_size (fork exit report)
        # is at least 90% of last rdb_active_cow_size.
        if { [s rdb_bgsave_in_progress] == 0 } {
            set final_cow [s rdb_last_cow_size]
            set cow_size [expr $cow_size * 0.9]
            if {$final_cow < $cow_size && $::verbose} {
                puts [exec tail -n 100 < [srv 0 stdout]]
            }
            assert_morethan_equal $final_cow $cow_size
        }
    }
}
} ;# system_name

exec cp -f tests/assets/scriptbackup.rdb $server_path
start_server [list overrides [list "dir" $server_path "dbfilename" "scriptbackup.rdb" "appendonly" "no"]] {
    # The RDB carries a "lua" aux field with a script, written by an older version.
    test {RDB with a lua script aux field still loads} {
        assert_equal [r ping] PONG
    }
}

start_server {overrides {forkless-infrastructure-enabled yes save ""}} {
    foreach {policy bgsave_type} {require-fork fork prefer-forkless forkless} {
        test "failed bgsave $bgsave_type prevents writes" {
            # Make sure the server saves an RDB on shutdown
            r config set save "900 1"

            r config set rdb-key-save-delay 10000000
            populate 1000
            r set x x
            r config set forkless-policy $policy
            if {$bgsave_type eq "forkless"} {
                # Inject a failure to make the save fail: a directory whose name
                # collides with the RDB file makes the final rename fail. We
                # can't just kill -9 like fork-based bgsave since there is no
                # child process.
                set rdb_path [file join [lindex [r config get dir] 1] [lindex [r config get dbfilename] 1]]
                file delete -force $rdb_path
                file mkdir $rdb_path
            }
            r bgsave
            wait_for_condition 50 100 {
                [s rdb_bgsave_in_progress] == 1
            } else {
                fail "$bgsave_type bgsave didn't start"
            }
            if {$bgsave_type ne "forkless"} {
                set pid1 [get_child_pid 0]
                catch {exec kill -9 $pid1}
            }
            r config set rdb-key-save-delay 0
            waitForBgsave r

            # make sure a read command succeeds
            assert_equal [r get x] x

            # make sure a write command fails
            assert_error {MISCONF *} {r set x y}

            r config set rdb-key-save-delay 0
            if {$bgsave_type eq "forkless"} {
                # Remove the blocking directory so the recovery save can succeed.
                file delete [file join [lindex [r config get dir] 1] [lindex [r config get dbfilename] 1]]
            }
            r config set forkless-policy $policy
            r bgsave
            waitForBgsave r

            # server is writable again
            r set x y
        } {OK}
    }
}

start_server {} {
    test {RDB Load from incompatible version preserves data} {
        # Set test keys
        r set testkey1 "value1"
        r set testkey2 "value2" 

        # Use RDB with version 987. 
        # This emulates a full sync from a server with a future version
        set server_dir [lindex [r config get dir] 1]
        set rdb_filename [lindex [r config get dbfilename] 1]
        set rdb_path "$server_dir/$rdb_filename"
        exec cp tests/assets/encodings-rdb987.rdb $rdb_path

        # Reload will trigger the rdbLoad code path with the RDBFLAGS_EMPTY_DATA flag
        catch {r debug reload nosave}
        
        # Check that version error appears in logs
        verify_log_message 0 "*Can't handle RDB format version*" 0

        # Verify we don't enter the flushing code path
        verify_no_log_message 0 "*RDB signature and version check passed*" 0

        # Verify our original data is not flushed
        assert_equal [r get testkey1] "value1"
        assert_equal [r get testkey2] "value2"
    }
}


start_server {overrides {forkless-infrastructure-enabled yes save ""}} {
    test {forkless-policy can be set to prefer-forkless with forkless-infrastructure-enabled} {
        r config set forkless-policy prefer-forkless
        assert_equal [lindex [r config get forkless-policy] 1] "prefer-forkless"
    }
}

start_server {overrides {forkless-infrastructure-enabled yes forkless-policy prefer-forkless}} {
    test {BGSAVE uses forkless when forkless-policy is prefer-forkless} {
        r set key value
        set result [r bgsave]
        assert_match "*Background saving started*" $result
        waitForBgsave r
        assert_equal [s rdb_last_bgsave_type] "forkless"
    }
}

start_server {overrides {forkless-policy require-fork}} {
    test {BGSAVE uses fork when forkless-policy is require-fork} {
        r set key value
        set result [r bgsave]
        assert_match "*Background saving started*" $result
        waitForBgsave r
        assert_equal [s rdb_last_bgsave_type] "fork"
    }
}

start_server {overrides {save ""}} {
    test {forkless-policy prefer-forkless is rejected without forkless-infrastructure-enabled} {
        # forkless-infrastructure-enabled defaults to no here.
        assert_error "*forkless-infrastructure-enabled yes*" {
            r config set forkless-policy prefer-forkless
        }
        # The value is unchanged and remains require-fork.
        assert_equal [lindex [r config get forkless-policy] 1] "require-fork"
    }
}

test {Server refuses to start with forkless-policy prefer-forkless and no forkless-infrastructure-enabled} {
    catch {exec $::VALKEY_SERVER_BIN --forkless-policy prefer-forkless} err
    assert_match {*forkless-infrastructure-enabled yes*} $err
}

test {Server starts with forkless-policy before forkless-infrastructure-enabled yes} {
    start_server {overrides {forkless-policy prefer-forkless forkless-infrastructure-enabled yes save ""}} {
        assert_equal [lindex [r config get forkless-policy] 1] "prefer-forkless"
    }
}

start_server {overrides {forkless-infrastructure-enabled yes forkless-policy prefer-forkless save ""}} {
    test {forkless-policy accepts require-fork and prefer-forkless} {
        foreach v {require-fork prefer-forkless} {
            r config set forkless-policy $v
            assert_equal [lindex [r config get forkless-policy] 1] $v
        }
        assert_error "*argument*" {r config set forkless-policy require-forkless}
    }
}

set foreign_update_path [tmpdir "server.rdb-foreign-update-opcode"]
start_server [list overrides [list dir $foreign_update_path] keep_persistence true] {
    r set existing value
    r save
}
set foreign_update_dump [file join $foreign_update_path dump.rdb]
set fd [open $foreign_update_dump rb]
fconfigure $fd -translation binary
set data [read $fd]
close $fd
set prefix "REDIS0011[string range $data 9 end-9]"
set inline "\xF2*3\r\n\$3\r\nSET\r\n\$8\r\ninjected\r\n\$3\r\nyes\r\n"
set tail "\xFF\x00\x00\x00\x00\x00\x00\x00\x00"
set fd [open $foreign_update_dump wb]
fconfigure $fd -translation binary
puts -nonewline $fd $prefix$inline$tail
close $fd

start_server_and_kill_it [list dir $foreign_update_path rdb-version-check relaxed] {
    test "Server rejects opcode 242 in a REDIS-magic RDB" {
        wait_for_condition 50 100 {
            [string match {*foreign type or opcode 242*} [exec tail -20 < [dict get $srv stdout]]]
        } else {
            fail "Server accepted opcode 242 in a REDIS-magic RDB"
        }
    }
}


} ;# tags
