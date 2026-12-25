// 取ってきた Drizzle の SQLite のテストを流す vitest の設定。run.mjs が環境変数で相手と組を選ぶ。
//   ORM_SUITES_BACKEND = upstream (上流の接続のまま) | sqlite | sqlite-reversed | dinf
import { join } from "node:path";
import { suitesDir } from "./paths.mjs";

const backend = process.env.ORM_SUITES_BACKEND;
const suite = process.env.ORM_SUITES_SUITE;
const drizzle = join(suitesDir, "src/drizzle");
const shim = (name) => join(suitesDir, "shim", `${name}.mjs`);

const SUITES = {
  "drizzle-orm": {
    root: join(drizzle, "integration-tests"),
    include: [
      "tests/sqlite/libsql.test.ts",
      "tests/sqlite/libsql-batch.test.ts",
      "tests/sqlite/d1.test.ts",
      "tests/sqlite/d1-batch.test.ts",
      "tests/relational/turso.test.ts",
    ],
    alias: [{ find: /^~\//, replacement: join(drizzle, "integration-tests/tests") + "/" }],
  },
  "drizzle-kit": {
    root: join(drizzle, "drizzle-kit"),
    include: [
      "tests/push/libsql.test.ts",
      "tests/push/sqlite.test.ts",
      "tests/introspect/libsql.test.ts",
      "tests/introspect/sqlite.test.ts",
      "tests/migrate/libsql-migrate.test.ts",
    ],
    alias: [
      { find: /^src\//, replacement: join(drizzle, "drizzle-kit/src") + "/" },
      { find: /^tests\//, replacement: join(drizzle, "drizzle-kit/tests") + "/" },
      { find: "@libsql/client/.", replacement: "@libsql/client" },
    ],
  },
};
const { root, include, alias } = SUITES[suite];

export default {
  root,
  resolve: {
    alias: [
      ...alias,
      ...(backend === "upstream"
        ? []
        : [
            { find: /^@libsql\/client(\/(\.|node|http|ws|sqlite3))?$/, replacement: shim("libsql") },
            { find: "@miniflare/d1", replacement: shim("d1") },
            { find: "@miniflare/shared", replacement: shim("d1") },
            { find: "better-sqlite3", replacement: shim("better-sqlite3") },
          ]),
    ],
  },
  test: {
    include,
    setupFiles: [join(suitesDir, "vitest-setup.mjs")],
    testTimeout: 60_000,
    hookTimeout: 60_000,
    pool: "forks",
    // 上流の接続は 1 つのファイルを共有し、どのテストも同じ名前の表を作り直すので、並べては流せない。
    fileParallelism: false,
    env: { LIBSQL_URL: backend === "upstream" ? `file:${join(suitesDir, "tmp")}/${process.pid}-${suite}.db` : ":memory:" },
    server: { deps: { inline: [/drizzle-orm/] } },
  },
};
