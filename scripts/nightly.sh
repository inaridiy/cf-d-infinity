#!/usr/bin/env bash
# 夜間の乱択の検査 (D∞ v2)。手元の計算機で、毎晩、新しい seed で流す。
#
#   scripts/nightly.sh                   # 既定: 上限 4 時間、並列 6、検査ごとに 60 seed
#   scripts/nightly.sh --hours 2 --procs 4 --seeds 30
#   scripts/nightly.sh --hours 12 --procs 10 --seeds 600 --from 900001   まとめて回す (範囲は夜間と重ならない)
#
# 流すのは、その時点の origin/main を取り出した worktree である。作業中のツリーには触らない。
# seed は日付から決める。同じ日に流し直すと同じ seed になり、日が変われば新しい seed になる。
# 結果は ${DINF_NIGHTLY_DIR:-$HOME/.dinf-nightly}/<日付>/ に置く (summary.txt に、検査ごとの通った数と落ちた seed)。
#
# v2 の乱択の試験は、seed の並びを試験ごとの環境変数 (コンマ区切り) で受け取る (下の CHECKS)。落ちた seed は、そのコミットで
#   SPLIT_SEEDS=<seed> npx vitest run test/split-chaos.test.ts -t "seed <seed>"
# のように流せば、同じように落ちる (シミュレータは決定的)。上限を超えた検査は、プロセスのグループごと止め、summary に
# 「止まった」と書く。
set -u
hours=4; procs=6; seeds=60; from=
while [ $# -gt 0 ]; do
  case "$1" in
    --hours) hours=$2; shift 2 ;;
    --procs) procs=$2; shift 2 ;;
    --seeds) seeds=$2; shift 2 ;;
    --from) from=$2; shift 2 ;;
    *) echo "usage: scripts/nightly.sh [--hours h] [--procs n] [--seeds n] [--from seed]" >&2; exit 2 ;;
  esac
done

# 試験のファイル (test/<名前>.test.ts) と、seed の並びを読む環境変数。
CHECKS="split-chaos:SPLIT_SEEDS online-ddl-chaos:DDL_SEEDS distributed-sql-concurrent:CONC_SEEDS elle-kv:ELLE_SEEDS known-input-units:UNIT_SEEDS q9-txn-staged-ddl-replays:STAGED_SEEDS phase2-gate-hardening:HARDENING_SEEDS backup-restore-chaos:BACKUP_SEEDS auto-split-chaos:AUTO_SPLIT_SEEDS point-read-serial:POINT_SEEDS key-order-serial:KEYORDER_SEEDS cost-oracle:COST_SEEDS declared-key-layout:KEYLAYOUT_SEEDS reads-after-own-writes:OWN_WRITES_SEEDS batch-prefetch:BATCH_SEEDS join-start:JOIN_START_SEEDS large-value-costs:LARGE_SEEDS read-set:READSET_SEEDS top-n-late-values:TOPN_SEEDS comparison-rewrites:CMP_SEEDS update-reads-itself:UPDATE_SEEDS alarm-owners:ALARM_SEEDS error-reach:REACH_SEEDS d1-batch-atomic:D1BATCH_SEEDS logical-dump:DUMP_SEEDS"

repo=$(cd "$(dirname "$0")/.." && pwd)
day=$(date +%F)
out="${DINF_NIGHTLY_DIR:-$HOME/.dinf-nightly}/$day${from:+-from$from}"
mkdir -p "$out"
exec >>"$out/nightly.log" 2>&1
echo "== $(date -Is) start: hours=$hours procs=$procs seeds=$seeds"

# 2 重に走らせない。
lock="${DINF_NIGHTLY_DIR:-$HOME/.dinf-nightly}/.lock"
if ! mkdir "$lock" 2>/dev/null; then echo "another nightly run holds $lock; exiting"; exit 0; fi
wt=$(mktemp -d "${TMPDIR:-/tmp}/dinf-nightly-XXXXXX")
cleanup() { cd "$repo" || cd /; git -C "$repo" worktree remove --force "$wt" >/dev/null 2>&1; rm -rf "$wt"; rmdir "$lock" 2>/dev/null; }
trap cleanup EXIT

# 流すコミット。既定は origin/main (DINF_NIGHTLY_REF で変えられる)。
ref=${DINF_NIGHTLY_REF:-origin/main}
git -C "$repo" fetch -q origin main || echo "fetch failed; using the local origin/main"
git -C "$repo" worktree add -q --detach "$wt" "$ref"
commit=$(git -C "$wt" rev-parse --short HEAD)
ln -s "$repo/packages/cf-d-infinity/node_modules" "$wt/packages/cf-d-infinity/node_modules"
echo "commit $commit" | tee "$out/commit"

# 日付ごとに違う seed の範囲。日数 × 10000 から始めるので、どの晩とも重ならない。
# --from を与えると、その seed から始める (まとめて回すとき。結果の置き場は <日付>-from<seed> になる)。
if [ -z "$from" ]; then from=$(( ($(date +%s) / 86400) % 100000 * 10000 + 1 )); fi
to=$(( from + seeds - 1 ))
total=$(( hours * 3600 ))
set -- $CHECKS
left=$#
reserve=$(( total / (left * 2) ))
deadline=$(( $(date +%s) + total ))

: > "$out/summary.txt"
echo "commit $commit, seeds $from..$to, ${total}s in all" >> "$out/summary.txt"
cd "$wt/packages/cf-d-infinity"
for check in $CHECKS; do
  file=${check%%:*}; var=${check#*:}
  left=$(( left - 1 ))
  start=$(date +%s)
  # 各検査は、全体の残りの時間から、後の検査に reserve ずつ残した分を使う。
  budget=$(( deadline - start - left * reserve ))
  parts="$out/$file"; rm -rf "$parts"; mkdir -p "$parts"
  # seed の範囲を procs 個に分け、それぞれを 1 つの vitest のプロセスで流す。名前に「seed」のない試験は流さない。
  (
    size=$(( (seeds + procs - 1) / procs ))
    for (( a = from; a <= to; a += size )); do
      b=$(( a + size - 1 )); [ "$b" -gt "$to" ] && b=$to
      env "$var=$(seq -s, "$a" "$b")" node node_modules/vitest/vitest.mjs run "test/$file.test.ts" -t "seed" \
        --reporter=json --outputFile="$parts/$a.json" >/dev/null 2>&1 &
    done
    wait
  ) &
  pid=$!
  timed_out=0
  while kill -0 "$pid" 2>/dev/null; do
    if [ $(( $(date +%s) - start )) -gt "$budget" ]; then
      pkill -KILL -P "$pid" 2>/dev/null; kill -KILL "$pid" 2>/dev/null
      timed_out=1
      break
    fi
    sleep 10
  done
  wait "$pid" 2>/dev/null
  # vitest の JSON の報告から、通った数と落ちた試験の名前 (seed を含む) を集める。
  report=$(node -e '
    const fs = require("node:fs");
    const dir = process.argv[1];
    let passed = 0;
    const failed = [];
    for (const f of fs.readdirSync(dir)) {
      let r;
      try { r = JSON.parse(fs.readFileSync(`${dir}/${f}`, "utf8")); } catch { failed.push(`(no report: ${f})`); continue; }
      for (const s of r.testResults ?? []) for (const t of s.assertionResults ?? []) {
        if (t.status === "passed") passed++;
        else if (t.status === "failed") failed.push(t.fullName);
      }
    }
    console.log(`${passed} passed, ${failed.length} failed`);
    for (const name of failed) console.log(`  ${name}`);
  ' "$parts")
  {
    echo; echo "## $file ($var, $(( $(date +%s) - start ))s)"
    echo "$report"
    [ "$timed_out" = 1 ] && echo "timeout: $file did not finish within ${budget}s (a time limit, not proof of a hang)"
  } >> "$out/summary.txt"
done
echo "== $(date -Is) done" >> "$out/nightly.log"
cat "$out/summary.txt"
