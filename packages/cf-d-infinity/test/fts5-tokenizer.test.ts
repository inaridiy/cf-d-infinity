import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";
import { tokenizeFtsText } from "../src/codec/fts";
import type { FtsTableSpec } from "../src/contracts/phase1";

const U1: FtsTableSpec = { tokenizer: "unicode61", removeDiacritics: 1, indexedColumns: [true] };
const U0: FtsTableSpec = { tokenizer: "unicode61", removeDiacritics: 0, indexedColumns: [true] };
const TG0: FtsTableSpec = { tokenizer: "trigram", caseSensitive: 0, indexedColumns: [true] };
const TG1: FtsTableSpec = { tokenizer: "trigram", caseSensitive: 1, indexedColumns: [true] };

function sqliteTokens(db: DatabaseSync, tbl: string, vtbl: string, text: string): string[] {
  db.exec(`DELETE FROM ${tbl}`);
  db.prepare(`INSERT INTO ${tbl}(rowid, x) VALUES (1, ?)`).run(text);
  return (
    db.prepare(`SELECT term FROM ${vtbl} ORDER BY offset ASC, term ASC`).all() as { term: string }[]
  ).map((r) => r.term);
}

describe("FTS5 tokenizer oracle (SQLite 3.51.3)", { timeout: 60_000 }, () => {
  it("matches SQLite unicode61 (remove_diacritics 0/1) and trigram on real-world multilingual samples", () => {
    const db = new DatabaseSync(":memory:");
    db.exec(`
      CREATE VIRTUAL TABLE u1 USING fts5(x, tokenize='unicode61 remove_diacritics 1');
      CREATE VIRTUAL TABLE u1v USING fts5vocab(u1, instance);
      CREATE VIRTUAL TABLE u0 USING fts5(x, tokenize='unicode61 remove_diacritics 0');
      CREATE VIRTUAL TABLE u0v USING fts5vocab(u0, instance);
      CREATE VIRTUAL TABLE tg0 USING fts5(x, tokenize='trigram case_sensitive 0');
      CREATE VIRTUAL TABLE tg0v USING fts5vocab(tg0, instance);
      CREATE VIRTUAL TABLE tg1 USING fts5(x, tokenize='trigram case_sensitive 1');
      CREATE VIRTUAL TABLE tg1v USING fts5vocab(tg1, instance);
    `);

    const samples = [
      "",
      "   ",
      "Hello, World! foo_bar 123-456",
      "Việt tiếng",
      "ΟΔΟΣ σ ς Σ",
      "µm μm",
      "か\u3099き がぎぐげご パピプペポ",
      "हिन्दी देवनागरी",
      "Café Cafe\u0301s \u0301a a\u0301 a\u0301\u0302b",
      "İ ı ß ﬁ ﬂ",
      "日本語の翻訳メモリ検索",
      "가나다라마바사",
      "a\u200Db a\u00ADb a\u0000b ab\u0000cd",
      "ab",
      "abc",
      "abİ",
      "🚀🔥✨🌟",
      "straße STRASSE naïve résumé",
    ];
    for (const s of samples) {
      expect(tokenizeFtsText(s, U1), `u1: ${JSON.stringify(s)}`).toEqual(sqliteTokens(db, "u1", "u1v", s));
      expect(tokenizeFtsText(s, U0), `u0: ${JSON.stringify(s)}`).toEqual(sqliteTokens(db, "u0", "u0v", s));
      expect(tokenizeFtsText(s, TG0), `tg0: ${JSON.stringify(s)}`).toEqual(sqliteTokens(db, "tg0", "tg0v", s));
      expect(tokenizeFtsText(s, TG1), `tg1: ${JSON.stringify(s)}`).toEqual(sqliteTokens(db, "tg1", "tg1v", s));
    }
    db.close();
  });

  it("matches SQLite across all 1,112,064 non-surrogate Unicode codepoints", () => {
    const db = new DatabaseSync(":memory:");
    db.exec(`
      CREATE VIRTUAL TABLE u1 USING fts5(x, tokenize='unicode61 remove_diacritics 1');
      CREATE VIRTUAL TABLE u1v USING fts5vocab(u1, instance);
      CREATE VIRTUAL TABLE u0 USING fts5(x, tokenize='unicode61 remove_diacritics 0');
      CREATE VIRTUAL TABLE u0v USING fts5vocab(u0, instance);
      CREATE VIRTUAL TABLE tg USING fts5(x, tokenize='trigram');
      CREATE VIRTUAL TABLE tgv USING fts5vocab(tg, instance);
    `);

    const checkUnicode = (tbl: string, vtbl: string, spec: FtsTableSpec) => {
      const ins = db.prepare(`INSERT INTO ${tbl}(rowid, x) VALUES (?, ?)`);
      db.exec("BEGIN");
      for (let cp = 0; cp <= 0x10ffff; cp++) {
        if (cp >= 0xd800 && cp <= 0xdfff) continue;
        ins.run(cp + 1, "a" + String.fromCodePoint(cp) + "b");
      }
      db.exec("COMMIT");
      const single = new Map<number, string>();
      for (const r of db.prepare(`SELECT doc, term FROM ${vtbl} WHERE term != 'a' AND term != 'b'`).all() as {
        doc: number;
        term: string;
      }[]) {
        single.set(r.doc - 1, r.term);
      }
      const diffs: string[] = [];
      for (let cp = 0; cp <= 0x10ffff; cp++) {
        if (cp >= 0xd800 && cp <= 0xdfff) continue;
        const got = tokenizeFtsText("a" + String.fromCodePoint(cp) + "b", spec);
        const exp = single.has(cp) ? [single.get(cp)!] : ["a", "b"];
        if (got.length !== exp.length || got.some((v, i) => v !== exp[i])) {
          diffs.push(`U+${cp.toString(16)}: got=${JSON.stringify(got)} exp=${JSON.stringify(exp)}`);
          if (diffs.length >= 10) break;
        }
      }
      expect(diffs, `${tbl} mismatches`).toEqual([]);
    };

    checkUnicode("u1", "u1v", U1);
    checkUnicode("u0", "u0v", U0);

    const inst = db.prepare("INSERT INTO tg(rowid, x) VALUES (?, ?)");
    db.exec("BEGIN");
    for (let cp = 0; cp <= 0x10ffff; cp++) {
      if (cp >= 0xd800 && cp <= 0xdfff) continue;
      inst.run(cp + 1, "ab" + String.fromCodePoint(cp));
    }
    db.exec("COMMIT");
    const tgMap = new Map<number, string>();
    for (const r of db.prepare("SELECT doc, term FROM tgv").all() as { doc: number; term: string }[]) {
      tgMap.set(r.doc - 1, r.term);
    }
    const tgDiffs: string[] = [];
    for (let cp = 0; cp <= 0x10ffff; cp++) {
      if (cp >= 0xd800 && cp <= 0xdfff) continue;
      const got = tokenizeFtsText("ab" + String.fromCodePoint(cp), TG0);
      const exp = tgMap.has(cp) ? [tgMap.get(cp)!] : [];
      if (got.length !== exp.length || got[0] !== exp[0]) {
        tgDiffs.push(`U+${cp.toString(16)}: got=${JSON.stringify(got)} exp=${JSON.stringify(exp)}`);
        if (tgDiffs.length >= 10) break;
      }
    }
    expect(tgDiffs, "trigram mismatches").toEqual([]);
    db.close();
  });
});
