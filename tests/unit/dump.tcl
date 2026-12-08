start_server {tags {"dump"}} {
    set db [expr {$::singledb ? 0 : 9}]

    test {DUMP / RESTORE are able to serialize / unserialize a simple key} {
        r set foo bar
        set encoded [r dump foo]
        r del foo
        list [r exists foo] [r restore foo 0 $encoded] [r ttl foo] [r get foo]
    } {0 OK -1 bar}

    test {RESTORE can set an arbitrary expire to the materialized key} {
        r set foo bar
        set encoded [r dump foo]
        r del foo
        r restore foo 5000 $encoded
        set ttl [r pttl foo]
        assert_range $ttl 3000 5000
        r get foo
    } {bar}

    test {RESTORE can set an expire that overflows a 32 bit integer} {
        r set foo bar
        set encoded [r dump foo]
        r del foo
        r restore foo 2569591501 $encoded
        set ttl [r pttl foo]
        assert_range $ttl (2569591501-3000) 2569591501
        r get foo
    } {bar}
    
    test {RESTORE can set an absolute expire} {
        r set foo bar
        set encoded [r dump foo]
        r del foo
        set now [clock milliseconds]
        r restore foo [expr $now+3000] $encoded absttl
        set ttl [r pttl foo]
        assert_range $ttl 2000 3100
        r get foo
    } {bar}

    test {RESTORE with relative TTL that overflows when basetime is added} {
        r set foo bar
        set encoded [r dump foo]
        r del foo
        assert_error "ERR invalid expire time in 'restore' command" {r restore foo 9223372036854775807 $encoded}
        assert_error "ERR invalid expire time in 'restore' command" {r restore foo 9223372036854770000 $encoded}
        assert_equal 0 [r exists foo]
    }

    test {RESTORE with ABSTTL in the past} {
        r set foo bar
        set encoded [r dump foo]
        set now [clock milliseconds]
        r debug set-active-expire 0
        r restore foo [expr $now-3000] $encoded absttl REPLACE
        catch {r debug object foo} e
        r debug set-active-expire 1
        set e
    } {ERR no such key} {needs:debug}

    test {RESTORE can set LRU} {
        r set foo bar
        set encoded [r dump foo]
        r del foo
        r config set maxmemory-policy allkeys-lru
        r restore foo 0 $encoded idletime 1000
        set idle [r object idletime foo]
        assert {$idle >= 1000 && $idle <= 1010}
        assert_equal [r get foo] {bar}
        r config set maxmemory-policy noeviction
    } {OK} {needs:config-maxmemory}
    
    test {RESTORE can set LFU} {
        r set foo bar
        set encoded [r dump foo]
        r del foo
        r config set maxmemory-policy allkeys-lfu
        r restore foo 0 $encoded freq 100
        set freq [r object freq foo]
        assert {$freq == 100}
        r get foo
        assert_equal [r get foo] {bar}
        r config set maxmemory-policy noeviction
    } {OK} {needs:config-maxmemory}

    test {RESTORE returns an error of the key already exists} {
        r set foo bar
        set e {}
        catch {r restore foo 0 "..."} e
        set e
    } {*BUSYKEY*}

    test {RESTORE can overwrite an existing key with REPLACE} {
        r set foo bar1
        set encoded1 [r dump foo]
        r set foo bar2
        set encoded2 [r dump foo]
        r del foo
        r restore foo 0 $encoded1
        r restore foo 0 $encoded2 replace
        r get foo
    } {bar2}

    test {RESTORE can detect a syntax error for unrecognized options} {
        catch {r restore foo 0 "..." invalid-option} e
        set e
    } {*syntax*}

    test {RESTORE should not store key that are already expired, with REPLACE will propagate it as DEL or UNLINK} {
        r del key1{t} key2{t}
        r set key1{t} value2
        r lpush key2{t} 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32 33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50 51 52 53 54 55 56 57 58 59 60 61 62 63 64 65

        r set key{t} value
        set encoded [r dump key{t}]
        set now [clock milliseconds]

        set repl [attach_to_propagation_stream]

        # Keys that have expired will not be stored.
        r config set lazyfree-lazy-server-del no
        assert_equal {OK} [r restore key1{t} [expr $now-5000] $encoded replace absttl]
        r config set lazyfree-lazy-server-del yes
        assert_equal {OK} [r restore key2{t} [expr $now-5000] $encoded replace absttl]
        assert_equal {0} [r exists key1{t} key2{t}]

        # Verify the propagate of DEL and UNLINK.
        assert_propagation_stream $repl {
            {select *}
            {del key1{t}}
            {unlink key2{t}}
        }

        close_propagation_stream $repl
    } {} {needs:repl}

    test {RESTORE key with future RDB version, strict version check} {
        #              str len  "bar"      RDB 222 CRC64 checksum
        #               |   |     |         |       |
        set bar_dump "\x00\x03\x62\x61\x72\xde\x00\x0fYUza\xd3\xec\xe0"
        assert_error {ERR DUMP payload version or checksum are wrong} {r restore foo 0 $bar_dump replace}
    }

    test {RESTORE key with future RDB version, relaxed version check} {
        r config set rdb-version-check relaxed 
        #               |type|len|           |  RDB  |      CRC64        |
        #               |str | 3 |   "bar"   |  222  |     checksum      |
        r restore foo 0 "\x00\x03\x62\x61\x72\xde\x00\x0fYUza\xd3\xec\xe0" replace
        r config set rdb-version-check strict
        assert_equal {bar} [r get foo]
    }

    test {DUMP of nonexistent key returns nil} {
        r dump nonexisting_key
    } {}

    test {RESTORE rejects zipmap with overlong field length encoding (CVE-2026-25243)} {
        # Craft a RESTORE payload containing a hash-zipmap (RDB type 9) where
        # the field-name length is encoded using the 5-byte format (0xfe prefix)
        # even though the actual length (3) fits in a single byte.
        #
        # The bug: zipmapValidateIntegrity() walks the zipmap using the actual
        # encoded size (5 bytes for 0xfe prefix), but zipmapNext() recalculates
        # the encoding size via zipmapEncodeLength(NULL, len) which returns 1
        # for lengths < 254.  This 4-byte mismatch causes zipmapNext() to read
        # at wrong offsets during the hash conversion loop after validation,
        # leading to invalid memory access (heap buffer over-read).
        #
        # Zipmap layout (2 entries, 24 bytes):
        #   02              - zmlen (2 entries)
        #   fe 03000000     - field length = 3, overlong 5-byte encoding
        #   616263          - "abc"
        #   03              - value length = 3
        #   00              - free = 0
        #   646566          - "def"
        #   03              - field length = 3 (normal, padding entry)
        #   676869          - "ghi"
        #   03              - value length = 3
        #   00              - free = 0
        #   6a6b6c          - "jkl"
        #   ff              - ZIPMAP_END
        #
        # Pre-patch: validation passes (overlong encoding walks in-bounds),
        # then zipmapNext() misaligns by 4 bytes, interpreting 0x61 ('a') as a
        # 97-byte field length → heap buffer over-read / crash.
        #
        # Post-patch: zipmapValidateIntegrity() rejects (l < 254 && s != 1).
        #
        # RESTORE payload: <type=09><rdb-string-len=18><zipmap><rdb-ver=5000><crc=0>

        r debug set-skip-checksum-validation 1
        set payload "\x09\x18\x02\xfe\x03\x00\x00\x00\x61\x62\x63\x03\x00\x64\x65\x66\x03\x67\x68\x69\x03\x00\x6a\x6b\x6c\xff\x50\x00\x00\x00\x00\x00\x00\x00\x00\x00"
        catch {r restore zipmap_test 0 $payload} err
        r debug set-skip-checksum-validation 0
        assert_match {*Bad data format*} $err
    } {} {needs:debug}

    test {RESTORE rejects stream with shared NACK across consumers} {
        # Create a valid stream with consumer group and two consumers
        r DEL mystream
        r XADD mystream 1-1 f v
        r XADD mystream 2-1 f v
        r XGROUP CREATE mystream grp 0
        r XREADGROUP GROUP grp consumer1 COUNT 1 STREAMS mystream ">"
        r XREADGROUP GROUP grp consumer2 COUNT 1 STREAMS mystream ">"

        set dump [r DUMP mystream]
        r DEL mystream

        # In the dump, consumer2's PEL entry contains message ID 2-1.
        # Replace it with 1-1 (same as consumer1's) to create a shared NACK.
        # Message ID 2-1 in big-endian: \x00\x00\x00\x00\x00\x00\x00\x02\x00\x00\x00\x00\x00\x00\x00\x01
        # Message ID 1-1 in big-endian: \x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x01
        # Find the last occurrence of ID 2-1 (in consumer2's PEL) and replace with 1-1
        set id_2_1 "\x00\x00\x00\x00\x00\x00\x00\x02\x00\x00\x00\x00\x00\x00\x00\x01"
        set id_1_1 "\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x01"

        # Find the last occurrence (consumer2's PEL entry, not the global PEL)
        set last_pos [string last $id_2_1 $dump]
        if {$last_pos == -1} {
            fail "Could not find message ID 2-1 in dump"
        }
        set corrupt_dump [string replace $dump $last_pos [expr {$last_pos + 15}] $id_1_1]

        # Skip CRC validation since we modified the payload
        r debug set-skip-checksum-validation 1
        catch {r RESTORE mystream 0 $corrupt_dump} err
        r debug set-skip-checksum-validation 0
        assert_match {*Bad data format*} $err
    } {} {needs:debug}
}
