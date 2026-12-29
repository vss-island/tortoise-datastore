#!/usr/bin/env bash
# Prints what CHANGELOG.md says about a version, and fails if that or the version in Cargo.toml
# doesn't fit the tag. A trial version such as v1.0.0-rc.1 has the text of 1.0.0.
# Usage: scripts/release-notes.sh TAG
set -euo pipefail
cd "$(dirname "$0")/.."

version=${1#v}
in_cargo=$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml | head -n 1)
if [ "$1" != "v$in_cargo" ]; then
    echo "The tag is $1, but Cargo.toml has version $in_cargo" >&2
    exit 1
fi

notes=$(awk -v title="## ${version%%-*}" '/^## / { found = $0 == title; next } found' CHANGELOG.md)
if [ -z "$notes" ]; then
    echo "CHANGELOG.md has no section \"## ${version%%-*}\"" >&2
    exit 1
fi
printf '%s\n' "$notes"
