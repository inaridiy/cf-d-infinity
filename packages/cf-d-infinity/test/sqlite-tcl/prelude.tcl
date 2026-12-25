# test/tester.tcl の代わり。SQL を流す手続きだけを、同じ名前と引数で用意する。期待値は使わない (答えは SQLite に聞く)。
# ここにない命令 (C API を呼ぶもの、故障を入れるもの、別の接続) に当たると、その場所から do_test の終わりまでを飛ばして数える。

namespace eval ::sqlite3 {}
set testdir .
set argv {}
set tcl_platform(platform) unix
set tcl_platform(byteOrder) littleEndian
set tcl_platform(wordSize) 8
set tcl_platform(os) Linux
set bitmask_size 64
array set G {isquick 1 issoak 0}
foreach v {sqlite_search_count sqlite_found_count sqlite_sort_count sqlite_like_count sqlite_open_file_count
           sqlite_current_time sqlite_query_plan sqlite_opentemp_count sqlite_max_blobsize DB SQLITE_MAX_LENGTH} { set $v 0 }
set SQLITE_MAX_LENGTH 1000000000
set SQLITE_MAX_COLUMN 2000
set SQLITE_MAX_SQL_LENGTH 1000000000
set SQLITE_MAX_EXPR_DEPTH 1000
set SQLITE_MAX_COMPOUND_SELECT 500
set SQLITE_MAX_FUNCTION_ARG 1000
set SQLITE_MAX_ATTACHED 10
set SQLITE_MAX_VARIABLE_NUMBER 32766
set SQLITE_MAX_LIKE_PATTERN_LENGTH 50000
expr {srand(1)}

set __test ""
set __null ""
set __deleted 0
set __file test.db
set __sqlerr ""

proc __skip {msg} {
  # 直前の SQL の誤りがそのまま上がってきたものは、もう記録してある。
  if {$::__sqlerr ne "" && $msg eq $::__sqlerr} return
  __host skip $::__test $msg
}
proc unknown {name args} { error "unresolved command: $name" }

# ---- 能力 ----
set __incapable {rtree geopoly icu icu_collations stat4 stat3 memorymanage memdebug debug shared_cache crashtest lookaside tclvar utf16
  wal incrblob pager_pragmas autovacuum unlock_notify codec fts1 fts2 fts3 fts4 fts3_unicode fts4_deferred api_armor
  ordered_set_aggregates update_delete_limit mmap snapshot threadsafe sqllog oversize_cell_check auth progress trace
  default_autovacuum long_double prefer_proxy_locking lock_proxy_pragmas curdir scanstatus cursorhints schema_version
  hiddencolumns rowid32 lfs direct_read has_codec load_ext deprecated percentile mutex deserialize dbpage_vtab dbstat unionvtab}
proc __cap {n} { expr {$n ni $::__incapable} }
proc capable {e} {
  regsub -all {[A-Za-z_][A-Za-z_0-9]*} $e {[__cap &]} e2
  return [expr $e2]
}
proc ifcapable {e code {else ""} {elsecode ""}} {
  if {[capable $e]} { set c [catch {uplevel 1 $code} r] } else { set c [catch {uplevel 1 $elsecode} r] }
  return -code $c $r
}
foreach n {vtab utf16 attach tempdb trigger view subquery compound floatingpoint foreignkey altertable explain fts3 fts5
           default_autovacuum autovacuum casesensitivelike long_double json1 windowfunc cte stat4 rtree wal like_match_blobs} {
  set sqlite_options($n) [__cap $n]
}
set sqlite_options(casesensitivelike) 0

# ---- 接続 ----
proc __bind {level sql} {
  set out {}
  foreach n [lrange [__host params $sql] 1 end] {
    set v [string range $n 1 end]
    if {[string index $n 0] ne "?" && [uplevel [expr {$level+1}] [list info exists $v]]} {
      set val [uplevel [expr {$level+1}] [list set $v]]
      if {[string is wideinteger -strict $val]} { set t i } elseif {[string is double -strict $val]} { set t r } else { set t t }
      lappend out $n $t $val
    } else { lappend out $n n "" }
  }
  return $out
}
# 結果の組 (列名の一覧と行の一覧) の一覧を返す。SQL の誤りは TCL の誤りにする。
proc __run {level sql} {
  set b [__bind [expr {$level+1}] $sql]
  set r [__host eval $::__test $sql $::__null {*}$b]
  if {[lindex $r 0] eq "err"} {
    set ::__sqlerr [lindex $r 1]
    error [lindex $r 1]
  }
  set ::__sqlerr ""
  set i 1
  set sets {}
  while {$i < [llength $r]} {
    set nc [lindex $r $i]
    set nr [lindex $r [incr i]]
    incr i
    set cols [lrange $r $i [expr {$i+$nc-1}]]
    incr i $nc
    set vals [lrange $r $i [expr {$i+$nc*$nr-1}]]
    incr i [expr {$nc*$nr}]
    lappend sets $cols $vals
  }
  return $sets
}
proc db {sub args} {
  switch -glob -- $sub {
    eval {
      while {[string match -without* [lindex $args 0]] || [string match -asdict [lindex $args 0]]} { set args [lrange $args 1 end] }
      set sets [__run 1 [lindex $args 0]]
      if {[llength $args] == 1} {
        set out {}
        foreach {cols vals} $sets { lappend out {*}$vals }
        return $out
      }
      set script [lindex $args end]
      set arr [expr {[llength $args] == 3 ? [lindex $args 1] : ""}]
      foreach {cols vals} $sets {
        set nc [llength $cols]
        if {$arr ne ""} { uplevel 1 [list set ${arr}(*) $cols] }
        for {set i 0} {$i < [llength $vals]} {incr i $nc} {
          foreach c $cols v [lrange $vals $i [expr {$i+$nc-1}]] {
            if {$arr ne ""} { uplevel 1 [list set ${arr}($c) $v] } else { uplevel 1 [list set $c $v] }
          }
          set rc [catch {uplevel 1 $script} r]
          switch -- $rc {
            0 - 4 {}
            3 { return "" }
            default { return -code $rc $r }
          }
        }
      }
      return ""
    }
    one* { return [lindex [lindex [__run 1 [lindex $args 0]] 1] 0] }
    exists { return [expr {[llength [lindex [__run 1 [lindex $args 0]] 1]] > 0}] }
    transaction {
      __run 1 [expr {[llength $args] == 2 ? "BEGIN [lindex $args 0]" : "BEGIN"}]
      set rc [catch {uplevel 1 [lindex $args end]} r]
      __run 1 [expr {$rc == 1 ? "ROLLBACK" : "COMMIT"}]
      return -code $rc $r
    }
    changes - total_changes - last_insert_rowid { return [lindex [__host scalar "SELECT $sub\()"] 0] }
    null* { if {[llength $args]} { set ::__null [lindex $args 0] }; return $::__null }
    errorcode { return 1 }
    func* - collate - cache - timeout - busy - enable_load_extension - config { return "" }
    status { return 0 }
    close { return "" }
    default { error "unresolved command: db $sub" }
  }
}
proc sqlite3 {args} {
  if {[lindex $args 0] ne "db"} { error "unresolved command: second connection" }
  set f [lindex $args 1]
  if {$::__deleted || $f in {"" :memory:} || $f ne $::__file} { __host reset }
  set ::__deleted 0
  set ::__file $f
  return ""
}
proc reset_db {args} { __host reset; set ::__deleted 0; set ::__file test.db; return "" }
proc forcedelete {args} { set ::__deleted 1; return "" }
proc delete_file {args} { set ::__deleted 1; return "" }
proc file {sub args} {
  switch -- $sub {
    delete { set ::__deleted 1; return "" }
    dirname { return . }
    tail - join { return [lindex $args end] }
    exists - size { return 0 }
    default { error "unresolved command: file $sub" }
  }
}

# ---- 手続き ----
proc execsql {sql {db db}} { uplevel [list $db eval $sql] }
proc execsql_timed {sql {db db}} { uplevel [list $db eval $sql] }
proc execsql_pp {sql {db db}} { uplevel [list $db eval $sql] }
proc catchsql {sql {db db}} {
  set r [catch [list uplevel [list $db eval $sql]] msg]
  return [list $r $msg]
}
proc execsql2 {sql {db db}} {
  set result {}
  $db eval $sql data { foreach f $data(*) { lappend result $f $data($f) } }
  return $result
}
proc sqlite3_exec {db sql} { list [catch {execsql2 $sql} msg] $msg }
proc stepsql {db sql} { if {[catch {execsql $sql} m]} { return [list 1 $m] }; return [list 0 {*}$m] }

proc __name {n} {
  if {[info exists ::testprefix] && [string is digit -strict [string index $n 0]]} { return $::testprefix-$n }
  return $n
}
proc fix_testname {v} { upvar $v n; set n [__name $n] }
proc do_test {name cmd args} {
  set ::__test [__name $name]
  if {[catch {uplevel #0 "$cmd;\n"} r]} { __skip $r }
  return ""
}
proc do_test_with_ansi_output {args} { uplevel do_test $args }
proc do_execsql_test {args} {
  set db db
  if {[lindex $args 0] eq "-db"} { set db [lindex $args 1]; set args [lrange $args 2 end] }
  uplevel do_test [list [lindex $args 0]] [list [list execsql [lindex $args 1] $db]]
}
proc do_timed_execsql_test {n sql args} { uplevel do_test [list $n] [list [list execsql $sql]] }
proc do_catchsql_test {n sql args} { uplevel do_test [list $n] [list [list catchsql $sql]] }
proc do_vmstep_test {n sql args} { uplevel do_test [list $n] [list [list execsql $sql]] }
proc do_realnum_test {n cmd args} { uplevel do_test [list $n] [list $cmd] }
proc do_filepath_test {n cmd args} { uplevel do_test [list $n] [list $cmd] }
proc do_eqp_test {n sql args} { uplevel do_test [list $n] [list [list execsql $sql]] }
proc do_eqp_execsql_test {n sql args} { uplevel do_test [list $n] [list [list execsql $sql]] }
proc do_select_tests {prefix args} {
  set query ""; set repair ""
  for {set i 0} {$i < [llength $args]-1} {incr i} {
    switch -glob -- [lindex $args $i] {
      -q* { set query [list execsql [lindex $args [incr i]]] }
      -t* { set query [lindex $args [incr i]] }
      -r* { set repair [lindex $args [incr i]] }
      -e* { incr i }
    }
  }
  eval $repair
  foreach {tn sql res} [lindex $args end] {
    uplevel do_test ${prefix}.$tn [list [list catchsql $sql]]
    if {$query ne ""} { uplevel do_test ${prefix}.$tn [list $query] }
    eval $repair
  }
}
proc finish_test {} { return "" }
proc integrity_check {args} { return "" }
proc verify_ex_errcode {args} { return "" }
proc delete_all_data {} { foreach t [db eval {SELECT name FROM sqlite_master WHERE type='table'}] { db eval "DELETE FROM '$t'" } }
proc drop_all_tables {{db db}} {
  foreach {t type} [db eval {SELECT name, type FROM sqlite_master WHERE type IN ('table','view') AND name NOT LIKE 'sqlite_%'}] {
    db eval "DROP $type \"$t\""
  }
}
proc drop_all_indexes {{db db}} {
  foreach t [db eval {SELECT name FROM sqlite_master WHERE type='index' AND sql LIKE 'create%'}] { db eval "DROP INDEX $t" }
}
proc cksum {{db db}} {
  set out {}
  foreach t [db eval {SELECT name FROM sqlite_master WHERE type='table' ORDER BY name}] { append out [db eval "SELECT * FROM \"$t\""] }
  return $out
}
proc dbcksum {args} { cksum }
proc allcksum {args} { cksum }

# 答えに関わらない命令。
foreach n {puts omit_test set_test_counter incr_ntest output1 output2 do_not_use_codec optimization_control sqlite3_db_config
           sqlite3_extended_result_codes sqlite3_soft_heap_limit sqlite3_hard_heap_limit sqlite3_memdebug_settitle finish_test_precleanup
           test_set_config_pagecache test_restore_config_pagecache after flush warning autoinstall_test_functions
           sqlite3_test_control_pending_byte sqlite3_test_control sqlite3_limit database_may_be_corrupt
           database_never_corrupt add_test_collate add_test_function add_alignment_test_collations load_static_extension
           register_echo_module save_prng_state restore_prng_state abuse_create_function sqlite_register_test_function
           register_dbstat_vtab speed_trial_init speed_trial_summary sqlite3_fts5_may_be_corrupt vfs_unlink_test
           sqlite3_create_function wal_set_journal_mode wal_check_journal_mode fts5_aux_test_functions
           sqlite3_fts5_register_matchinfo sqlite3_fts5_create_tokenizer} { proc $n {args} { return "" } }
# 故障を入れる試験は、SQLite の内部の検査なので、まとめて 1 件として数える。
foreach n {do_faultsim_test do_malloc_test do_ioerr_test do_multiclient_test} { proc $n {args} [list error "unresolved command: $n"] }
proc permutation {} { return "" }
proc presql {} { return "" }
proc isquick {} { return 1 }
proc working_64bit_int {} { return 1 }
proc wal_is_wal_mode {} { return 0 }
proc wal_is_capable {} { return 0 }
proc nonzero_reserved_bytes {} { return 0 }
proc sqlite3_connection_pointer {db} { return $db }
proc clang_sanitize_address {} { return 0 }
proc speed_trial {n m u sql} { execsql $sql }
