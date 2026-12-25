import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";
import { ftsTokenizerOf, tokenizeFtsText } from "../src/codec/fts-tokenizer";
import { bytesToHex } from "../src/codec/key";
import type { FtsTableSpec } from "../src/contracts/phase1";
import { parseFts5Config } from "../src/sql/fts-config";
import { SeededRng } from "./sim/virtual-runtime";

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

/**
 * 同じ文面を SQLite と D∞ のトークナイザに掛け、語の並びが違う文面を返す。porter は文字の途中でも切るので、バイト列で比べる。
 */
function mismatches(config: string, texts: readonly (string | Uint8Array)[]): (string | Uint8Array)[] {
  const db = new DatabaseSync(":memory:");
  const args = `x, tokenize="${config}"`;
  db.exec(`CREATE VIRTUAL TABLE t USING fts5(${args}); CREATE VIRTUAL TABLE v USING fts5vocab(t, instance); BEGIN`);
  const insert = db.prepare("INSERT INTO t(rowid, x) VALUES (?, ?)");
  texts.forEach((text, i) => insert.run(i, text));
  db.exec("COMMIT");
  const expected: string[][] = texts.map(() => []);
  for (const r of db.prepare("SELECT doc, hex(term) AS h FROM v ORDER BY doc, offset").all() as { doc: number; h: string }[])
    expected[r.doc]!.push(r.h.toLowerCase());
  db.close();
  const tokenizer = ftsTokenizerOf({ tokenize: parseFts5Config("t", args).tokenize, indexedColumns: [true] });
  return texts.filter((text, i) => {
    const got: string[] = [];
    tokenizer.tokenize(typeof text === "string" ? new TextEncoder().encode(text) : text, (term) => got.push(bytesToHex(term)));
    return got.join() !== expected[i]!.join();
  });
}

function chunked(items: readonly string[], size: number): string[] {
  const out: string[] = [];
  for (let i = 0; i < items.length; i += size) out.push(items.slice(i, i + size).join(""));
  return out;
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

  const POOLS: readonly (readonly string[])[] = [
    ("caresses ponies cats feed agreed plastered motoring sing conflated troubled sized hopping tanned falling hissing fizzed " +
      "failing filing happy sky relational conditional rational valenci hesitanci digitizer conformabli radicalli differentli " +
      "vileli analogousli vietnamization predication operator feudalism decisiveness hopefulness callousness formaliti " +
      "sensitiviti sensibiliti triplicate formative formalize electriciti electrical hopeful goodness revival allowance " +
      "inference airliner gyroscopic adjustable defensible irritant replacement adjustment dependent adoption homologou " +
      "communism activate angulariti homologous effective bowdlerize probate rate cease controll roll aed ing s ss ies yes " +
      "Running RUNNERS Connected generalizations oscillators x yy ion tion ational").split(" "),
    ["café", "naïve", "Ångström", "Đặng", "Việt", "tiếng", "ÉCOLE", "ﬁn", "straße", "İstanbul", "ı", "ǖ", "ṩ", "Ⅷ", "ệ", "Ṥ"],
    ["Москва", "ёлка", "Йод", "ΟΔΟΣ", "ΐ", "ά", "שלום", "مرحبا", "हिन्दी", "ไทย", "가나다", "ქართული"],
    ["日本語", "全文検索", "の", "が", "か\u3099", "ﾊﾟ", "東京都", "Ａｂｃ", "𠮷野家", "々", "ー"],
    ["🚀", "👨‍👩‍👧", "✨", "🇯🇵", "❤️", "①", "½", "²", "€", "№"],
    ["\u0301", "\u0302", "\u0323", "\u0345", "\u20dd", "\u200d", "\ufeff", "\u00ad", "\ufffe", "\u{10ffff}", "\u{e000}", "\u{10400}"],
    [" ", " ", "  ", "-", "_", ".", ",", "'", '"', "/", "@", "#", "+", "\t", "\n", "\0", "　", "、", "。", "\u00a0"],
  ];
  const randomText = (rng: SeededRng): string => {
    let out = "";
    for (let n = 1 + rng.int(0, 12); n > 0; n--) {
      const word =
        rng.int(0, 12) === 0
          ? String.fromCodePoint([rng.int(0, 0x500), rng.int(0, 0xd800), 0xe000 + rng.int(0, 0x102000)][rng.int(0, 3)]!)
          : rng.pick(rng.pick(POOLS));
      out += word + (rng.int(0, 3) ? " " : "");
    }
    return out;
  };

  it("tokenizes generated text and arbitrary bytes as SQLite does, for every built-in tokenizer and option", () => {
    const configs = [
      "unicode61",
      "unicode61 remove_diacritics 0",
      "unicode61 remove_diacritics 1",
      "unicode61 remove_diacritics 2",
      "unicode61 tokenchars '-_.@#'",
      "unicode61 separators 'aeè日'",
      "unicode61 tokenchars '🚀、\u0301' separators 'の1'",
      "unicode61 tokenchars 'xé' separators 'xé' tokenchars '+'",
      "unicode61 categories 'L*'",
      "unicode61 categories 'L* N* Co Mn S*'",
      "unicode61 categories 'Lo Nd P* Zs' remove_diacritics 0",
      "unicode61 categories ''",
      "unicode61 categories 'M* Cn Cc'",
      "ascii",
      "ascii tokenchars '-_é' separators 'eE'",
      "porter",
      "porter unicode61 remove_diacritics 2 tokenchars '-'",
      "porter ascii",
      "porter porter",
      "porter trigram",
      "trigram",
      "trigram case_sensitive 1",
      "trigram remove_diacritics 1",
      "trigram remove_diacritics 2 case_sensitive 0",
      "PORTER Unicode61 REMOVE_DIACRITICS 0",
    ];
    const rng = new SeededRng(20261225);
    const inputs: (string | Uint8Array)[] = POOLS.flat();
    for (let i = 0; i < 1500; i++) inputs.push(randomText(rng));
    for (let i = 0; i < 300; i++) inputs.push(Uint8Array.from({ length: rng.int(0, 24) }, () => rng.int(0, 256)));
    for (const config of configs) expect(mismatches(config, inputs), config).toEqual([]);
  });

  it("folds and classifies every non-surrogate codepoint as SQLite does", () => {
    const all: string[] = [];
    for (let cp = 0; cp <= 0x10ffff; cp++) if (cp < 0xd800 || cp > 0xdfff) all.push(String.fromCodePoint(cp));
    // 折り畳みの規則も符号の表も BMP と第 1 面にしかない。残りの面は、既定の設定で全ての文字を、ほかの設定で両端を見る。
    const edges = all.filter((c) => {
      const cp = c.codePointAt(0)!;
      return cp < 0x20000 || (cp & 0xffff) < 0x400 || (cp & 0xffff) > 0xfc00;
    });
    // 語の途中と語の先頭に、文字を 1 度ずつ置く。行をまとめるのは速さのためである。
    const inside = (chars: readonly string[]) => chunked(chars.map((c) => `a${c}b `), 128);
    const leading = (chars: readonly string[]) => chunked(chars.map((c) => `${c}b `), 128);
    expect(mismatches("unicode61", inside(all))).toEqual([]);
    for (const n of [0, 1, 2]) {
      expect(mismatches(`unicode61 remove_diacritics ${n}`, inside(edges))).toEqual([]);
      expect(mismatches(`unicode61 remove_diacritics ${n}`, leading(edges))).toEqual([]);
    }
    expect(mismatches("trigram", chunked(edges, 128))).toEqual([]);
    expect(mismatches("trigram remove_diacritics 1", chunked(edges, 128))).toEqual([]);
    for (const c of "Cc Cf Cn Cs Co Ll Lm Lo Lt Lu LC Mc Me Mn Nd Nl No Pc Pd Pe Pf Pi Po Ps Sc Sk Sm So Zl Zp Zs".split(" "))
      expect(mismatches(`unicode61 categories '${c}'`, chunked(edges, 128))).toEqual([]);
  });
});
