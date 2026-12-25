# SQLite の TCL テスト 1 本を、制限したインタプリタ (interp create -safe) の中で評価し、SQL を親 (extract.ts) へ渡す。
#
#   tclsh extract.tcl <prelude.tcl> <file.test> <取り込んでよい .tcl の置き場>
#
# 取得したファイルは信用しないデータとして扱う。子のインタプリタには exec / open / file / socket / load / exit などがなく、
# 外へ出られる口は、SQL を渡す __host と、名前を限った source だけである。SQL は親の Node が、メモリ上の SQLite で実行して答えを
# 返すので、答えに依る TCL の制御 (foreach、if、for) もそのまま動く。
#
# 1 行 1 要求。欄は空白で区切り、各欄は "=" + base64(UTF-8)。
fconfigure stdin -encoding utf-8 -translation lf -buffering line
fconfigure stdout -encoding utf-8 -translation lf -buffering full
proc enc {s} { return "=[binary encode base64 [encoding convertto utf-8 $s]]" }
proc host {args} {
  set out {}
  foreach a $args { lappend out [enc $a] }
  puts stdout [join $out " "]
  flush stdout
  if {[gets stdin line] < 0} exit
  set res {}
  foreach f [split $line " "] {
    lappend res [encoding convertfrom utf-8 [binary decode base64 [string range $f 1 end]]]
  }
  return $res
}
lassign $argv prelude file libdir
proc slurp {path} {
  set f [open $path r]
  fconfigure $f -encoding utf-8
  set s [read $f]
  close $f
  return $s
}
set child [interp create -safe]
interp alias $child __host {} host
set allowed {fts5_common.tcl}
proc source_lib {path} {
  global allowed libdir child
  set tail [file tail $path]
  if {$tail in $allowed} { interp eval $child [list uplevel #0 [slurp [file join $libdir $tail]]] }
  return ""
}
interp alias $child source {} source_lib
interp eval $child [slurp $prelude]
interp eval $child [list set argv0 [file tail $file]]

# 最上位の命令を 1 つずつ評価する。1 つが解決できなくても、次の命令から続ける。
set cmd ""
foreach line [split [slurp $file] "\n"] {
  append cmd $line "\n"
  if {![info complete $cmd]} continue
  set rc [catch {interp eval $child $cmd} msg]
  set cmd ""
  if {$rc == 2} break
  if {$rc != 0} { interp eval $child [list __skip $msg] }
}
host done
