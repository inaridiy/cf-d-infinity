#!/usr/bin/env bash
# main へ入れる前に、この計算機で流す検査 (D∞ v2)。
#
# GitHub の CI は、push と PR のたびには走らない (遅く、GitHub に負荷を掛けるので、持ち主がやめた)。
# 代わりに、変更を main へ入れる前に、これを手元で流す。
#
#   scripts/check.sh            型検査、束ね (WASM と node_modules がないことの確認)、全テスト、sqllogictest の全件、
#                               パッケージの作成確認、create-cf-d-infinity の試験と作成確認 (4 分ほど)
#   scripts/check.sh --quick    型検査、束ね、全テストだけ (2 分ほど)
#   scripts/check.sh --models   加えて、形式モデルの検査 (specs/check.sh。Q1 から Q11 の 197 件、10 分ほど)
# 時間は 16 コアの計算機で 2026-12-16 に測った値 (型検査 5 秒、束ね 3 秒、全テスト 94 秒、sqllogictest の全件 121 秒、
# パッケージ 6 秒、形式モデル 536 秒)。
#
# --quick を付けずに流すとき、specs/ が main と違っていれば、--models を付けなくても形式モデルの検査を流す。モデルを変えたのに
# 検査を流さないまま main へ入れる、ということが起きないようにするためである。--quick では流さず、そのことを知らせる
# (--quick は手早く回すための型検査・束ね・テストだけで、main へ入れる前の検査には使わない)。
#
# sqllogictest の教材 (test/slt/ の *.test) は git に入れない。test/slt/runner.ts の resolveSltPath が、test/slt/ か、
# 持ち主の計算機の取得済みの置き場から読む。select1 から select5 は test/slt/fetch.sh で取得できる。
#
# 失敗した段があれば、最後に一覧を出して、0 でない値で終わる。段ごとの出力は、表示するディレクトリに残る。
set -u
cd "$(dirname "$0")/.."
root=$PWD
quick=0; models=0
for a in "$@"; do
  case "$a" in
    --quick) quick=1 ;;
    --models) models=1 ;;
    *) echo "usage: scripts/check.sh [--quick] [--models]" >&2; exit 2 ;;
  esac
done

# specs/ に、main との差分か、コミットしていない変更があるか。
if ! git diff --quiet main -- specs 2>/dev/null || [ -n "$(git status --porcelain -- specs 2>/dev/null)" ]; then
  if [ "$models" = 1 ]; then :
  elif [ "$quick" = 1 ]; then echo "specs/ differs from main: run without --quick (or with --models) before merging, to check the formal models"
  else echo "specs/ differs from main: the formal models will be checked too"; models=1
  fi
fi

logs=$(mktemp -d "${TMPDIR:-/tmp}/dinf-check-XXXXXX")
failed=()
# step <名前> <ディレクトリ> <コマンド...>
step() {
  local name=$1 dir=$2; shift 2
  local log="$logs/$(printf '%s' "$name" | tr -c 'a-zA-Z0-9' '-').log" start=$SECONDS
  if (cd "$root/$dir" && "$@") >"$log" 2>&1; then
    printf '  ok    %-34s %4ds\n' "$name" $((SECONDS - start))
  else
    printf '  FAIL  %-34s %4ds  %s\n' "$name" $((SECONDS - start)) "$log"
    failed+=("$name")
  fi
}

pkg=packages/cf-d-infinity
cli=packages/create-cf-d-infinity
echo "checks (logs in $logs)"
step "typecheck" $pkg npm run typecheck
# lib/ を作り、WASM・node_modules・cloudflare:workers 以外の外部の import がないこと、lib/client.js に実行層がないことを確かめる。
step "build" $pkg npm run build
# sim の組と workerd (Miniflare) の組。並列を 4 に抑える (workerd の試験は 1 つのフォークで、sim の後に流れる)。
step "tests" $pkg npx vitest run --maxWorkers=4
if [ "$quick" = 0 ]; then
  # SLT_FULL=1 を読む試験だけを、教材の全件で流し直す (既定の tests では先頭の一部)。
  step "sqllogictest full" $pkg env SLT_FULL=1 npx vitest run --maxWorkers=4 \
    test/distributed-sql-e2e.test.ts test/q6-q8-mpp-replays.test.ts test/sql-compat-audit.test.ts
  step "package" $pkg npm pack --dry-run
  step "cli tests" $cli npm test
  step "cli package" $cli npm pack --dry-run
fi
if [ "$models" = 1 ]; then step "formal models" specs ./check.sh; fi

if [ ${#failed[@]} -gt 0 ]; then
  echo "failed: ${failed[*]}"
  exit 1
fi
echo "all checks passed"
