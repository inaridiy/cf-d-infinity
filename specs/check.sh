#!/usr/bin/env bash
# D∞ v2 形式モデル一括検査 (Quint + TLC)
#   green:   TLC 全探索で違反なし
#   red:     意図的に壊した変種で TLC が反例を検出 (= 成功)
#   witness: 到達可能性 (not(到達したい状態) で反例 = vacuous でない確認)
#   tests:   quint test による決定的シナリオ通過
set -u
cd "$(dirname "$0")"

if [ -d "$PWD/.tools/jdk" ]; then
  export JAVA_HOME="$PWD/.tools/jdk"
  export PATH="$PWD/.tools/jdk/bin:$PATH"
elif [ -d "/home/inaridiy/newsqloncf/specs/.tools/jdk" ]; then
  export JAVA_HOME="/home/inaridiy/newsqloncf/specs/.tools/jdk"
  export PATH="/home/inaridiy/newsqloncf/specs/.tools/jdk/bin:$PATH"
fi

if [ -x "$PWD/node_modules/.bin/quint" ]; then
  QUINT="$PWD/node_modules/.bin/quint"
elif [ -x "/home/inaridiy/newsqloncf/specs/node_modules/.bin/quint" ]; then
  QUINT="/home/inaridiy/newsqloncf/specs/node_modules/.bin/quint"
else
  QUINT="npx quint"
fi

pass=0; fail=0
ok()   { pass=$((pass+1)); printf '  ok   %s\n' "$1"; }
bad()  { fail=$((fail+1)); printf '  FAIL %s\n' "$1"; }

tlc_config=()
if [ -n "${TLC_CONFIG:-}" ]; then tlc_config=(--tlc-config="$TLC_CONFIG"); fi

port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
server=(--server-endpoint="localhost:$port")

verdict() {
  if printf '%s\n' "$1" | grep -q '\[violation\]'; then echo violation
  elif printf '%s\n' "$1" | grep -q '\[ok\] No violation found'; then echo ok
  else echo none; fi
}

verify_expect() {
  local expect=$1 file=$2 mod=$3 inv=$4 label=${5:-"green   "} out
  out=$($QUINT verify --backend=tlc "${server[@]}" ${tlc_config[@]+"${tlc_config[@]}"} --main="$mod" --invariant="$inv" "$file" 2>&1)
  local states got
  states=$(printf '%s\n' "$out" | grep -oE '[0-9,]+ distinct states found' | tail -1)
  got=$(verdict "$out")
  case "$expect:$got" in
    ok:ok) ok "green    $mod $inv ($states)" ;;
    ok:violation) bad "green    $mod $inv (violation found)"; printf '%s\n' "$out" | tail -8 ;;
    violation:violation) ok "$label $mod $inv ($states)" ;;
    violation:ok) bad "$label $mod $inv (no violation found)"; printf '%s\n' "$out" | tail -8 ;;
    *) bad "$label $mod $inv (no verdict: checker failed)"; printf '%s\n' "$out" | tail -10 ;;
  esac
}
green()   { verify_expect ok "$@"; }
red()     { verify_expect violation "$@" "red     "; }
witness() { verify_expect violation "$@" "witness "; }

tests() {
  local file=$1 mod=$2 out
  out=$($QUINT test --main="$mod" "$file" 2>&1)
  if printf '%s\n' "$out" | grep -qE 'failed|error'; then
    bad "test     $mod"
    printf '%s\n' "$out" | grep -E 'failed|Error|error' | head -5
  else
    ok "test     $mod ($(printf '%s\n' "$out" | grep -oE '[0-9]+ passing'))"
  fi
}

echo "== D∞ v2 Quint/TLC verification =="
# Phase 0 models (Q1, Q2, Q3, Q7) will be registered here.

printf '\nPassed: %d, Failed: %d\n' "$pass" "$fail"
[ "$fail" -eq 0 ]
