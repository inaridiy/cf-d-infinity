#!/usr/bin/env bash
# 本物の Cloudflare で 1 度流す確認 (D∞ v2)。Cloudflare に置くので、持ち主に頼まれたときにだけ流す (AGENTS.md の規則 6)。
#
#   scripts/cloudflare-check.sh          一時的な R2 の bucket と Worker を置き、Hrana (@libsql/client) で SQL を流して確かめ、
#                                        Worker を消す
#   scripts/cloudflare-check.sh --keep   調べるために Worker を消さずに残す。後で `npx wrangler delete --name <名前> --force` で消す
#
# 置くのは packages/cf-d-infinity/wrangler.jsonc と同じ構成 (6 つの DO、DINF_R2、Cron なし) である。名前を dinf-check-<乱数> に、
# R2 の bucket を同じ名前の新しい bucket に変え、workers_dev を開き、CPU の上限を 1 回 5 秒にする (止まらない処理が費用を
# 積まないように)。bucket は前の確認の WAL や .sst と混ざらないよう毎回作る。トークン (DINF_AUTH_TOKEN) は毎回乱数で作り、
# Worker と一緒に消える。wrangler が Cloudflare にログインしている必要がある (`npx wrangler login`)。
#
# bucket には、全てのオブジェクトを 1 日で消す lifecycle の規則を付ける。保守のアラームが R2 へ書いた WAL と .sst が残っている
# うちは bucket を消せないので、最後に消せなければ、1 日後に消す命令を表示する。
#
# 費用: 確かめる SQL は Hrana の要求 30 回ほどで、Worker と DO の要求・CPU・行の読み書き・R2 の操作は、どれも Workers Paid の
# 含まれる量の端数にとどまる。DO はアラームで WAL を R2 へ流した後は何もしない (Cron Trigger を置かない)。
set -u
cd "$(dirname "$0")/../packages/cf-d-infinity"
keep=0
for a in "$@"; do
  case "$a" in
    --keep) keep=1 ;;
    *) echo "usage: scripts/cloudflare-check.sh [--keep]" >&2; exit 2 ;;
  esac
done

name="dinf-check-$(openssl rand -hex 3)"
token=$(openssl rand -hex 24)
mkdir -p .wrangler
cfg="$PWD/.wrangler/$name.jsonc"
smoke="$PWD/.wrangler/$name-smoke.mjs"
deployed=0
bucket_made=0
cleanup() {
  rm -f "$cfg" "$smoke"
  if [ "$deployed" = 1 ]; then
    if [ "$keep" = 1 ]; then
      echo "kept $name; delete it with: npx wrangler delete --name $name --force"
    else
      echo "deleting $name"
      npx wrangler delete --name "$name" --force || echo "could not delete $name; delete it by hand"
    fi
  fi
  if [ "$bucket_made" = 1 ] && [ "$keep" = 0 ]; then
    npx wrangler r2 bucket delete "$name" >/dev/null 2>&1 \
      || echo "the R2 bucket $name still holds objects; its lifecycle rule empties it within a day. Then: npx wrangler r2 bucket delete $name"
  fi
}
trap cleanup EXIT

echo "creating the R2 bucket $name"
npx wrangler r2 bucket create "$name" </dev/null || exit 1
bucket_made=1
npx wrangler r2 bucket lifecycle add "$name" expire-all --expire-days 1 --force </dev/null || exit 1

# wrangler.jsonc から作る。注釈の行を除いて JSON として読み、名前、bucket、workers_dev、CPU の上限だけを変える。
node -e '
  const fs = require("node:fs");
  const [cfg, name, dir] = process.argv.slice(1);
  const c = JSON.parse(fs.readFileSync("wrangler.jsonc", "utf8").split("\n").filter((l) => !/^\s*\/\//.test(l)).join("\n"));
  c.name = name;
  c.main = `${dir}/${c.main}`;
  c.r2_buckets = c.r2_buckets.map((b) => (b.binding === "DINF_R2" ? { ...b, bucket_name: name } : b));
  delete c.triggers;
  c.workers_dev = true;
  c.limits = { cpu_ms: 5000 };
  fs.writeFileSync(cfg, JSON.stringify(c, null, 2));
' "$cfg" "$name" "$PWD"

echo "deploying $name"
deployed=1
out=$(npx wrangler deploy -c "$cfg" --var "DINF_AUTH_TOKEN:$token" 2>&1 | sed -e "s/$token/<token>/g")
echo "$out"
url=$(printf '%s\n' "$out" | grep -oE 'https://[a-z0-9.-]+\.workers\.dev' | head -1)
if [ -z "$url" ]; then echo "no workers.dev URL in the deploy output"; exit 1; fi

# 新しい workers.dev の名前は、引けるようになるまで少しかかる。
for i in $(seq 1 30); do
  code=$(curl -s -o /dev/null -w '%{http_code}' -H "authorization: Bearer $token" "$url/v3")
  [ "$code" = 200 ] && break
  sleep 2
done
if [ "$code" != 200 ]; then echo "$url does not answer (last status $code)"; exit 1; fi

# Hrana の上で、自動確定・batch・対話の取引 (baton の stream は DINF_SESSION)・制約の誤り・索引・lastInsertRowid・トークンを確かめる。
cat > "$smoke" <<'EOF'
import { createClient } from "@libsql/client";
const url = process.env.DINF_LIVE_URL;
const db = createClient({ url, authToken: process.env.DINF_LIVE_TOKEN, intMode: "bigint" });
const failures = [];
const check = (what, got, want) => {
  const ok = JSON.stringify(got, (_, v) => (typeof v === "bigint" ? String(v) : v)) === JSON.stringify(want, (_, v) => (typeof v === "bigint" ? String(v) : v));
  console.log(`${ok ? "ok  " : "FAIL"} ${what}`);
  if (!ok) failures.push(`${what}: got ${JSON.stringify(got, (_, v) => (typeof v === "bigint" ? String(v) : v))}`);
};
const one = async (sql) => (await db.execute(sql)).rows[0];
await db.execute("CREATE TABLE smoke (id INTEGER PRIMARY KEY, v TEXT NOT NULL)");
await db.batch(Array.from({ length: 50 }, (_, i) => ({ sql: "INSERT INTO smoke VALUES (?, ?)", args: [i + 1, `v${i + 1}`] })), "write");
check("batch of 50 rows", Object.values(await one("SELECT count(*), sum(id) FROM smoke")), [50n, 1275n]);
const rolled = await db.transaction("write");
await rolled.execute("INSERT INTO smoke VALUES (100, 'x')");
check("a transaction reads its own write", Object.values((await rolled.execute("SELECT count(*) FROM smoke")).rows[0]), [51n]);
await rolled.rollback();
check("rollback leaves nothing", Object.values(await one("SELECT count(*) FROM smoke")), [50n]);
const committed = await db.transaction("write");
await committed.execute("UPDATE smoke SET v = 'y' WHERE id = 1");
await committed.execute("INSERT INTO smoke VALUES (101, 'z')");
await committed.commit();
check("commit", Object.values(await one("SELECT count(*), (SELECT v FROM smoke WHERE id = 1) FROM smoke")), [51n, "y"]);
try {
  await db.execute("INSERT INTO smoke VALUES (1, 'dup')");
  check("duplicate key is refused", "no error", "SQLITE_CONSTRAINT");
} catch (e) {
  check("duplicate key is refused", /SQLITE_CONSTRAINT/.test(`${e.code} ${e.message}`) ? "SQLITE_CONSTRAINT" : `${e.code} ${e.message}`, "SQLITE_CONSTRAINT");
}
await db.execute("CREATE INDEX smoke_v ON smoke (v)");
check("lookup through a new index", Object.values(await one("SELECT id FROM smoke WHERE v = 'v25'")), [25n]);
const ins = await db.execute("INSERT INTO smoke (v) VALUES ('auto')");
check("lastInsertRowid", typeof ins.lastInsertRowid, "bigint");
check("no token, no answer", (await fetch(`${url}/v3`)).status, 401);
db.close();
if (failures.length) {
  console.log(`\n${failures.length} failed:\n  ${failures.join("\n  ")}`);
  process.exit(1);
}
console.log("\nall live checks passed");
EOF
echo "running the live checks against $url"
DINF_LIVE_URL="$url" DINF_LIVE_TOKEN="$token" node "$smoke"
status=$?
echo "live checks exited with $status"
exit $status
