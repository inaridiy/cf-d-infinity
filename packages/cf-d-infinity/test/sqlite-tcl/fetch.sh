#!/bin/sh
# SQLite のソース (パブリックドメイン) から、TCL テストだけを取り出す。版は、オラクルの node:sqlite (Node 24) と同じ 3.51.3。
# 取り出したものは test/sqlite-tcl/.src/ に置き、git には入れない。
set -eu
cd "$(dirname "$0")"
name=sqlite-src-3510300
sha256=f8a67a1f5b5cae7c6d42f0994ca7bf1a4a5858868c82adc9fc1340bed5eb8cd2
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
curl -sSfL -o "$tmp/src.zip" "https://www.sqlite.org/2026/$name.zip"
echo "$sha256  $tmp/src.zip" | sha256sum -c - >/dev/null || { echo "checksum mismatch: $name.zip" >&2; exit 1; }
unzip -q "$tmp/src.zip" "$name/test/*.test" "$name/test/*.tcl" \
  "$name/ext/fts5/test/*.test" "$name/ext/fts5/test/*.tcl" -d "$tmp"
rm -rf .src .cache
mkdir -p .src
mv "$tmp/$name/test" .src/test
mv "$tmp/$name/ext/fts5/test" .src/fts5
echo "$name" > .src/VERSION
echo "fetched $name: $(ls .src/test/*.test .src/fts5/*.test | wc -l) test files"
