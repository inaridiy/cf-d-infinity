// どのテストファイルを流すか。D∞ が設計として持たないものだけを、理由を付けて外す。
// 「D∞ がまだ受け付けない構文」のファイル (トリガ、VIEW、外部キーなど) は外さない。拒否として数えるためである。

interface Exclusion {
  readonly reason: string;
  readonly pattern: RegExp;
}

export const EXCLUSIONS: readonly Exclusion[] = [
  {
    reason: "runner scripts and the test tools themselves",
    pattern: /^(all|full|quick|veryquick|extraquick|permutations|mallocAll|memleak|soak|async\d*|tester|testrunner|crash_all)$/,
  },
  {
    reason: "fault injection (malloc, I/O errors, crashes, interrupts)",
    pattern: /((?<!^de)fault\w*|malloc\w*|ioerr\w*|_err)$|^(crash\w*|writecrash|aggerror|oserror|diskfull|interrupt2?|fts5interrupt|savepoint6|ctime|softheap1|shrink|gcfault|instrfault|pendingrace)$/,
  },
  {
    reason: "file format, corruption and recovery",
    pattern: /corrupt|fuzz001|^(filefmt|format4|dbfuzz\w*|reservebytes|zerodamage|recover|sqldiff1|analyzer1|dbdata|dbpage|imposter1|shortread1|readonly|rdonly|bigfile2?|8_3_names|backcompat|varint|altermalloc\w*)$/,
  },
  {
    reason: "pager, journal, page cache, vacuum and storage tuning",
    pattern: /^(pager\w*|journal\d|jrnlmode\d?|memjournal\d?|mjournal|subjournal|cache|cacheflush|cachespill|pcache2?|mmap\w*|btree\w*|pagesize|autovacuum2?|incrvacuum\d?|vacuum\w*|vacuum-into|bigmmap|chunksize|fallocate|sync2?|securedel2?|nockpt|nolock|cksumvfs|avfs|memsubsys\d|mem5|lookaside|rowallock|sorterref|tempdb2?|exclusive2?|stat|io|filectrl|ptrchng|bitvec|sort4)$/,
  },
  { reason: "write-ahead log", pattern: /^(wal\w*|e_wal\w*)$/ },
  {
    reason: "locks, shared cache, threads and several connections to one file",
    pattern: /^(lock\d?|sharedA?B?\d?|shared_err|sharedlock|busy2?|thread\w*|notify\d|unixexcl|external_reader|superlock|shmlock|snapshot\w*|win32\w*|unlock\w*|symlink2?|multiplex\d?|quota\w*|quota-glob|mutex\d|dataversion1|manydb|openv2|tkt2854|fts5multiclient|vtab_shared|fts3shared|syscall|rollback2|schema2|schema3|schema6)$/,
  },
  { reason: "ATTACH", pattern: /^(attach\d?|tkt1873|atomic2)$/ },
  {
    reason: "C and Tcl API (statements, blobs, hooks, authorizer, backup, extensions)",
    pattern: /^(capi\w*|bind2?|bindxfer|tclsqlite|tableapi|e_blob\w*|incrblob\w*|blob_\w*|hook2?|auth\d?|alterauth2?|progress|trace\d?|backup\d?|stmt|stmtvtab1|stmtrand|loadext2?|scanstatus2?|e_uri|uri2?|colmeta|misuse|dbstatus2?|session|rbu|init|carray\w*|main|cffault|close|contrib_\w+|sqllimits1|sqllog|resetdb|subtype1|normalize|cursorhint2?|errofst1|extension01|enc\d?|utf16align|badutf2?|atomic|quickcheck|queryonly|delete_db|fordelete|cost2|offset1|mallocK|memdb\d?|unhex_\w+|trustschema1|fts5connect|fts5fuzz1|basexx1)$/,
  },
  { reason: "command-line shell", pattern: /^shell\w*$/ },
  {
    reason: "virtual tables other than fts5",
    pattern: /^(vtab\w*|bestindex\w*|fts3\w*|fts4\w*|fts-9fd058691|rtree|closure01|fuzzer\d|spellfix\d?|amatch1|swarmvtab\d?|unionvtab|zipfile2?|csv01|intarray|tabfunc01|rowvaluevtab|fuzz-oss1|e_fts3|icu|tkt3871)$/,
  },
  { reason: "speed tests", pattern: /^speed\w*$/ },
  { reason: "random SQL generators (not repeatable without the Tcl RNG and the C library)", pattern: /^fuzz\d?$/ },
  {
    reason: "fts5 on-disk segments, merging, secure delete and custom tokenizers written in C or Tcl",
    pattern: /^fts5(corrupt\w*|merge\d?|optimize\d?|segment\w*|dlidx|doclist|bigpl|hash|secure\d?|auxdata|origintext\d?|tokendata|determin|vocab2?|config|synonym2?|rowid|integrity2?|version|ubsan|locale|limits)$/,
  },
];

export function exclusionReason(name: string): string | undefined {
  return EXCLUSIONS.find((e) => e.pattern.test(name))?.reason;
}
