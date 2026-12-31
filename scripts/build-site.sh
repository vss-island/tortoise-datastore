#!/usr/bin/env bash
# Builds the documentation website from README.md, CHANGELOG.md and docs/, into target/site/html.
# Needs mdBook: https://github.com/rust-lang/mdBook/releases
set -euo pipefail
cd "$(dirname "$0")/.."

code=https://github.com/vss-island/tortoise-datastore/blob/main
out=target/site
rm -rf "$out"
mkdir -p "$out/src"
cp site/book.toml site/tables.css "$out"
cp site/SUMMARY.md docs/*.md "$out/src"
cp README.md "$out/src/index.md"
cp CHANGELOG.md "$out/src/changelog.md"

# On the website all pages are in one folder, and links to code lead to GitHub.
sed -i.bak -E \
    -e 's#\]\(docs/#](#g' \
    -e 's#\]\(CHANGELOG\.md#](changelog.md#g' \
    -e '/^These pages are also a \[website\]/d' \
    -e "s#\]\((\.github|clients|scripts|src|tests)/#]($code/\1/#g" \
    "$out/src/index.md" "$out/src/changelog.md"
for page in docs/*.md; do
    sed -i.bak -E \
        -e 's#\]\(\.\./README\.md#](index.md#g' \
        -e 's#\]\(\.\./CHANGELOG\.md#](changelog.md#g' \
        -e "s#\]\(\.\./#]($code/#g" \
        "$out/src/$(basename "$page")"
done
rm "$out"/src/*.bak

mdbook build "$out" --dest-dir "$PWD/$out/html"
