tags {"check-rdb external:skip"} {
    test {Check old valid RDB} {
        catch {
            exec $::VALKEY_CHECK_RDB_BIN tests/assets/encodings.rdb
        } result
        assert_match {*\[offset ??\] \\o/ RDB looks OK! \\o/*} $result
    }

    test {Check --output without a file name prints usage} {
        catch {
            exec $::VALKEY_CHECK_RDB_BIN tests/assets/encodings.rdb --output
        } result
        assert_match {Usage: *} $result
    }

    test {Check foreign RDB without unknown data} {
        catch {
            exec $::VALKEY_CHECK_RDB_BIN tests/assets/encodings-rdb12.rdb
        } result
        assert_match {*\[offset ?\] Foreign RDB version 12 detected*} $result
        assert_match {*\[offset ???\] \\o/ RDB looks OK, but loading requires config 'rdb-version-check relaxed'*} $result
    }

    test {Check foreign RDB with unknown data} {
        catch {
            exec $::VALKEY_CHECK_RDB_BIN tests/assets/encodings-rdb75-unknown-types.rdb
        } result
        assert_match {*\[offset ?\] Foreign RDB version 75 detected*} $result
        assert_match {*--- RDB ERROR DETECTED ---*} $result
        assert_match {*\[offset ??\] Unknown object type 150 in RDB file with foreign version 75*} $result
        assert_no_match {*RDB looks OK*} $result
    }

    test {Check future RDB without unknown data} {
        catch {
            exec $::VALKEY_CHECK_RDB_BIN tests/assets/encodings-rdb987.rdb
        } result
        assert_match {*\[offset ?\] Future RDB version 987 detected*} $result
        assert_match {*\[offset ??\] \\o/ RDB looks OK, but loading requires config 'rdb-version-check relaxed'*} $result
    }

    test {Check future RDB with unknown data} {
        catch {
            exec $::VALKEY_CHECK_RDB_BIN tests/assets/encodings-rdb987-unknown-types.rdb
        } result
        assert_match {*\[offset ?\] Future RDB version 987 detected*} $result
        assert_match {*--- RDB ERROR DETECTED ---*} $result
        assert_match {*\[offset ??\] Unknown object type 150 in RDB file with future version 987*} $result
        assert_no_match {*RDB looks OK*} $result
    }

    test {Check RDB stats when the highest selected DB has no keys} {
        # SELECTDB 2, EOF, zero checksum.
        set rdb [tmpfile empty-last-db.rdb]
        write_binary_file $rdb [binary format a9H* REDIS0009 fe02ff0000000000000000]
        catch {
            exec $::VALKEY_CHECK_RDB_BIN $rdb --stats --format info
        } result
        assert_match {*db.2.type.string.keys.total:0*} $result
    }
}

tags {"check-rdb network external:skip"} {
    start_server {} {
        test "valkey-check-rdb validates an LZF-compressed RDB" {
            r config set rdbcompression yes
            r flushall
            r set lzf:key [string repeat "payload " 200]
            r save

            set dump_rdb [file join [lindex [r config get dir] 1] dump.rdb]
            set failed [catch {
                exec $::VALKEY_CHECK_RDB_BIN $dump_rdb --stats --format info
            } result]

            assert_equal 0 $failed
            assert_match {*RDB looks OK!*} $result
            assert_match {*Checksum OK*} $result
            assert_match {*type.string.keys.total:1*} $result
        }

        test "test valkey-check-rdb stats with empty RDB" {
            r flushall
            r save
            set dump_rdb [file join [lindex [r config get dir] 1] dump.rdb]
            catch {
                exec $::VALKEY_CHECK_RDB_BIN $dump_rdb --stats --format info
            } result
            assert_match "*db.0.type.string.keys.total:0*" $result
            assert_match "*db.0.type.stream.keys.total:0*" $result
        }

        test "test valkey-check-rdb stats key space" {
            r select 0
            for {set i 10} {$i < 20} {incr i} {
                set key [string repeat "$i" 10]
                set value [string repeat "$i" 100]
                r set $key $value
            }
            r select 1
            for {set i 60} {$i < 70} {incr i} {
                set key [string repeat "$i" 10]
                for {set j 10} {$j < 20} {incr j} {
                    set field [string repeat "$j" 10]
                    set field_value [string repeat "$j" 10]
                    r xadd $key * $field $field_value
                }
            }
            r save
            
            set dump_rdb [file join [lindex [r config get dir] 1] dump.rdb]
            catch {
                exec $::VALKEY_CHECK_RDB_BIN $dump_rdb --stats --format info
            } result

            assert_match "*db.0.type.string.keys.total:10*" $result
            assert_match "*db.1.type.stream.keys.total:10*" $result
        }
    }
}
