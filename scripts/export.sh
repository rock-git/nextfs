#!/bin/bash
# Copy the file set in scripts/paths.txt (+ tests, cmake) from a 3FS checkout,
# renaming the namespace to nextfs and moving tests/ to test/unit/. Read-only on 3FS.
# usage: scripts/export.sh <3FS root>
set -e
SRC=${1:?usage: export.sh <3FS root>}
cd "$(dirname "$0")/.."
while read -r p; do mkdir -p "$(dirname "$p")"; cp -p "$SRC/$p" "$p"; done < scripts/paths.txt
for d in common/net common/serde main; do mkdir -p "test/unit/$d"; cp -rp "$SRC/tests/$d/." "test/unit/$d/"; done
cp -p "$SRC/tests/GtestHelpers.h" test/unit/
find src test/unit -type f -print0 | xargs -0 sed -E -i 's/\bnamespace hf3fs\b/namespace nextfs/g; s/\bhf3fs::/nextfs::/g; s#"tests/#"test/unit/#g'
mkdir -p cmake
cp -p "$SRC"/cmake/{CompileFlags,Sanitizers}.cmake cmake/
cp -p "$SRC/LICENSE" LICENSE
git -C "$SRC" rev-parse HEAD > UPSTREAM_COMMIT
