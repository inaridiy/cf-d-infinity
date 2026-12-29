#!/usr/bin/env bash
# D∞ v2 形式モデル一括検査 (Quint + TLC)
#   green:   TLC 全探索で違反なし
#   red:     意図的に壊した変種で TLC が反例を検出 (= 成功)
#   witness: 到達可能性 (not(到達したい状態) で反例 = vacuous でない確認)
#   tests:   quint test による決定的シナリオ通過
set -u
cd "$(dirname "$0")" || exit 1

if [ -d "$PWD/.tools/jdk" ]; then
  export JAVA_HOME="$PWD/.tools/jdk"
  export PATH="$PWD/.tools/jdk/bin:$PATH"
elif [ -d "/home/inaridiy/newsqloncf/specs/.tools/jdk" ]; then
  export JAVA_HOME="/home/inaridiy/newsqloncf/specs/.tools/jdk"
  export PATH="/home/inaridiy/newsqloncf/specs/.tools/jdk/bin:$PATH"
fi

if [ -x "$PWD/node_modules/.bin/quint" ]; then
  QUINT=("$PWD/node_modules/.bin/quint")
elif [ -x "/home/inaridiy/newsqloncf/specs/node_modules/.bin/quint" ]; then
  QUINT=("/home/inaridiy/newsqloncf/specs/node_modules/.bin/quint")
else
  QUINT=(npx quint)
fi

pass=0; fail=0
ok()   { pass=$((pass+1)); printf '  ok   %s\n' "$1"; }
bad()  { fail=$((fail+1)); printf '  FAIL %s\n' "$1"; }

tlc_config=()
if [ -n "${TLC_CONFIG:-}" ]; then tlc_config=(--tlc-config="$TLC_CONFIG"); fi

use_free_port() {
  local port
  port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
  server=(--server-endpoint="localhost:$port")
}
use_free_port

# TLC は invariant 以外のエラーでも [violation] を返す。反例の種類と探索完了を確認する。
verify_expect() {
  local expect=$1 file=$2 mod=$3 inv=$4 label=${5:-green} out states elapsed started=$SECONDS rc=0
  out=$("${QUINT[@]}" verify --backend=tlc --verbosity=3 "${server[@]}" "${tlc_config[@]}" \
    --main="$mod" --invariant="$inv" "$file" 2>&1) || rc=$?
  states=$(grep -oE '[0-9,]+ distinct states found' <<<"$out" | tail -1)
  elapsed=$(grep -oE "\[[a-z]+\].*\([0-9]+ms\)" <<<"$out" | grep -oE "[0-9]+ms" | tail -1)
  local summary="$label $mod $inv ($states, TLC ${elapsed:-?}, total $((SECONDS-started))s)"
  if [[ -n "$states" && "$expect" == ok && $rc == 0 &&
        "$out" == *'0 states left on queue.'* && "$out" == *'[ok] No violation found'* ]]; then
    ok "$summary"
  elif [[ -n "$states" && "$expect" == violation && $rc != 0 &&
          "$out" == *'Invariant q_inv is violated.'* && "$out" == *'[violation]'* ]]; then
    ok "$summary"
  else
    bad "$summary (expected $expect)"
    tail -30 <<<"$out"
  fi
}
green()   { verify_expect ok "$@"; }
red()     { verify_expect violation "$@" red; }
witness() { verify_expect violation "$@" witness; }

tests() {
  local file=$1 mod=$2 out
  if out=$("${QUINT[@]}" test --main="$mod" "$file" 2>&1) && [[ $out =~ ([1-9][0-9]*)' passing' ]]; then
    ok "test $mod (${BASH_REMATCH[1]} passing)"
  else
    bad "test $mod"
    tail -20 <<<"$out"
  fi
}

# 時間のかかるモデルは、残りのモデルと並行して別の組で検査し、結果を最後に出す。
lane_pids=(); lane_logs=()
lane() {
  local log
  log=$(mktemp)
  (
    pass=0; fail=0
    use_free_port
    "$1"
    [ "$fail" -eq 0 ]
  ) >"$log" 2>&1 &
  lane_pids+=($!); lane_logs+=("$log")
}
trap 'kill "${lane_pids[@]}" 2>/dev/null; rm -f "${lane_logs[@]}"' EXIT

q4b=q4b_catalog_lease
tests "$q4b.qnt" "$q4b"
red "$q4b.qnt" q4b_red_every_statement_asks asksBounded
red "$q4b.qnt" q4b_red_takeover_keeps_name leaseCovered
red "$q4b.qnt" q4b_red_join_earlier_ask answersFresh
red "$q4b.qnt" q4b_red_wait_forever noStall
witness "$q4b.qnt" "$q4b" noTakeover
witness "$q4b.qnt" "$q4b" noSharedAnswer
green "$q4b.qnt" "$q4b" safe
