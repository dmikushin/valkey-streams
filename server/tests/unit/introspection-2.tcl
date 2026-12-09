proc cmdstat {cmd} {
    return [cmdrstat $cmd r]
}

start_server {tags {"introspection"}} {

    test {TTL, TYPE and EXISTS do not alter the last access time of a key} {
        r set foo bar
        after 3000
        r ttl foo
        r type foo
        r exists foo
        assert {[debug_object_field foo lru_seconds_idle] >= 2}
    } {} {needs:debug}

    test {command stats for EXPIRE} {
        r config resetstat
        r SET foo bar
        r EXPIRE foo 0
        assert_match {*calls=1,*} [cmdstat expire]
        assert_match {} [cmdstat del]
    } {} {needs:config-resetstat}

    test {command stats for XREAD BLOCK} {
        r config resetstat
        r XADD list * f foo
        r XREAD BLOCK 0 STREAMS list 0
        assert_match {*calls=1,*} [cmdstat xread]
    } {} {needs:config-resetstat}

    test {command stats for MULTI} {
        r config resetstat
        r MULTI
        r set foo{t} bar
        r XADD foo2{t} * f bar
        r EXPIRE foo2{t} 0
        r EXEC
        assert_match {*calls=1,*} [cmdstat multi]
        assert_match {*calls=1,*} [cmdstat exec]
        assert_match {*calls=1,*} [cmdstat set]
        assert_match {*calls=1,*} [cmdstat expire]
        assert_match {*calls=1,*} [cmdstat xadd]
    } {} {needs:config-resetstat}

    test {COMMAND COUNT get total number of commands} {
        assert_morethan [r command count] 0
    }

    test {COMMAND DOCS allows XX with GT or LT for expiry commands} {
        foreach command {
            expire expireat pexpire pexpireat
        } {
            set docs [dict get [r command docs $command] $command]
            set condition [lindex [dict get $docs arguments] 2]
            set alternatives [dict get $condition arguments]
            assert_equal NX [dict get [lindex $alternatives 0] token]

            set xx_comparison [lindex $alternatives 1]
            assert_equal block [dict get $xx_comparison type]
            set options [dict get $xx_comparison arguments]
            assert_equal XX [dict get [lindex $options 0] token]
            assert_equal {optional} [dict get [lindex $options 0] flags]

            set comparison [lindex $options 1]
            assert_equal {optional} [dict get $comparison flags]
            set comparisons [dict get $comparison arguments]
            assert_equal GT [dict get [lindex $comparisons 0] token]
            assert_equal LT [dict get [lindex $comparisons 1] token]
        }
    }

    test {COMMAND DOCS marks absolute expiry timestamps as unix-time} {
        foreach command {expireat pexpireat} {
            set docs [dict get [r command docs $command] $command]
            set timestamp [lindex [dict get $docs arguments] 1]
            assert_match {unix-time-*} [dict get $timestamp name]
            assert_equal unix-time [dict get $timestamp type]
        }
    }

    test {COMMAND GETKEYS GET} {
        assert_equal {key} [r command getkeys get key]
    }

    test {COMMAND GETKEYS EXEC} {
        assert_equal {} [r command getkeys exec]
        assert_equal {key} [r command getkeys exec ifeq key value]
    }

    test {COMMAND GETKEYSANDFLAGS} {
        assert_equal {{k1 {OW update}}} [r command getkeysandflags set k1 v1]
        assert_equal {{k1 {RM delete}} {k2 {RM delete}}} [r command getkeysandflags del k1 k2]
        assert_equal {{k1 {RW update}}} [r command getkeysandflags xadd k1 * f v]
        assert_equal {{k1 {RO access}} {k2 {RO access}}} [r command getkeysandflags xread streams k1 k2 0 0]
    }

    test {COMMAND GETKEYSANDFLAGS EXEC} {
        assert_equal {} [r command getkeysandflags exec]
        assert_equal {{key {RO access}}} [r command getkeysandflags exec ifeq key value]
    }

    test {COMMAND GETKEYS XGROUP} {
        assert_equal {key} [r command getkeys xgroup create key groupname $]
    }

    test {COMMAND GETKEYS MORE THAN 256 KEYS} {
        set all_keys [list]
        set numkeys 260
        for {set i 1} {$i <= $numkeys} {incr i} {
            lappend all_keys "key$i"
        }
        # More keys than the static key buffer of getKeysResult holds.
        assert_equal $all_keys [r command getkeys XREAD STREAMS {*}$all_keys {*}[lrepeat $numkeys 0]]
    }

    test "COMMAND LIST syntax error" {
        assert_error "ERR syntax error*" {r command list bad_arg}
        assert_error "ERR syntax error*" {r command list filterby bad_arg}
        assert_error "ERR syntax error*" {r command list filterby bad_arg bad_arg2}
    }

    test "COMMAND LIST WITHOUT FILTERBY" {
        set commands [r command list]
        assert_not_equal [lsearch $commands "set"] -1
        assert_not_equal [lsearch $commands "client|list"] -1
    }

    test "COMMAND LIST FILTERBY ACLCAT against nonexistent category" {
        assert_equal {} [r command list filterby aclcat non_existing_category]
    }

    test "COMMAND LIST FILTERBY ACLCAT - list all commands/subcommands" {
        set commands [r command list filterby aclcat stream]
        assert_not_equal [lsearch $commands "xadd"] -1
        assert_not_equal [lsearch $commands "xgroup|create"] -1

        # Negative check, a command that should not be here
        assert_equal [lsearch $commands "set"] -1
    }

    test "COMMAND LIST FILTERBY PATTERN - list all commands/subcommands" {
        # Exact command match.
        assert_equal {set} [r command list filterby pattern set]
        assert_equal {get} [r command list filterby pattern get]

        # Return the parent command and all the subcommands below it.
        set commands [r command list filterby pattern config*]
        assert_not_equal [lsearch $commands "config"] -1
        assert_not_equal [lsearch $commands "config|get"] -1

        # We can filter subcommands under a parent command.
        set commands [r command list filterby pattern config|*re*]
        assert_not_equal [lsearch $commands "config|resetstat"] -1
        assert_not_equal [lsearch $commands "config|rewrite"] -1

        # We can filter subcommands across parent commands.
        set commands [r command list filterby pattern c*help]
        assert_not_equal [lsearch $commands "client|help"] -1
        assert_not_equal [lsearch $commands "config|help"] -1

        # Negative check, command that doesn't exist.
        assert_equal {} [r command list filterby pattern non_exists]
        assert_equal {} [r command list filterby pattern non_exists*]
    }

    test {COMMAND INFO of invalid subcommands} {
        assert_equal {{}} [r command info get|key]
        assert_equal {{}} [r command info config|get|key]
    }

    test {COMMAND INFO subcommands field uses array not set type in RESP3 for commands with no subcommands} {
        r hello 3
        r readraw 1
        r deferred 1
        r command info ping
        assert_equal [r read] {*1}   ;# outer array: 1 command
        assert_equal [r read] {*10}  ;# command info: 10 fields
        assert_equal [r read] {$4}   ;# name (bulk string type)
        assert_equal [r read] {ping} ;# name value
        assert_equal [r read] {:-1}  ;# arity
        set flags_hdr [r read]       ;# flags (~N set)
        for {set i 0} {$i < [string range $flags_hdr 1 end]} {incr i} { r read }
        assert_equal [r read] {:0}   ;# first_key
        assert_equal [r read] {:0}   ;# last_key
        assert_equal [r read] {:0}   ;# step
        set acl_hdr [r read]         ;# acl_categories (~N set)
        for {set i 0} {$i < [string range $acl_hdr 1 end]} {incr i} { r read }
        set tips_hdr [r read]        ;# tips (~N set)
        set tips_count [string range $tips_hdr 1 end]
        for {set i 0} {$i < $tips_count} {incr i} { r read ; r read }
        assert_equal [r read] {~0}   ;# key_specs: correctly a Set
        set subcommands_hdr [r read] ;# subcommands: should be Array not Set
        r readraw 0
        r deferred 0
        r hello 2
        assert_equal {*0} $subcommands_hdr
    } {} {resp3}

    foreach cmd {SET GET XADD XLEN PING} {
        test "$cmd command will not be marked with movablekeys" {
            set info [lindex [r command info $cmd] 0]
            assert_no_match {*movablekeys*} [lindex $info 2]
        }
    }

    foreach cmd {XREAD XREADGROUP EXEC} {
        test "$cmd command is marked with movablekeys" {
            set info [lindex [r command info $cmd] 0]
            assert_match {*movablekeys*} [lindex $info 2]
        }
    }

}
