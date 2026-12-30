#!/usr/bin/env bash
# Download an Apache archive, check its SHA-512 and unpack it.
# Usage: fetch_apache.sh ARCHIVE_PATH TARGET_DIR [TAR_OPTION...]
set -euo pipefail

url="https://archive.apache.org/dist/$1"
target=$2
shift 2
file=$(mktemp)
fetch() { curl -fsSL --retry 5 --retry-all-errors --connect-timeout 30 "$@"; }

fetch -o "$file" "$url"
# Older releases wrap the checksum over several lines, so drop all whitespace first.
expected=$(fetch "$url.sha512" | tr -d '[:space:]' | grep -oiE '[0-9a-f]{128}' | head -n 1 | tr 'A-F' 'a-f')
echo "$expected  $file" | sha512sum --check --quiet -

mkdir -p "$target"
tar -xzf "$file" -C "$target" --strip-components 1 "$@"
rm "$file"
