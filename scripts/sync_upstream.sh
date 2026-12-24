#!/bin/bash
# Bring upstream 3FS changes to the exported files into this repo (3FS is only read).
# usage: scripts/sync_upstream.sh <3FS root> [new commit, default HEAD]
set -e
SRC=${1:?usage: sync_upstream.sh <3FS root> [commit]}
NEW=$(git -C "$SRC" rev-parse "${2:-HEAD}")
cd "$(dirname "$0")/.."
OLD=$(cat UPSTREAM_COMMIT)
[ "$OLD" = "$NEW" ] && { echo "already at $NEW"; exit 0; }
PATHS=$(cat scripts/paths.txt; echo tests/common/net tests/common/serde tests/main tests/GtestHelpers.h)
# Three-way merge per file, with upstream's namespace and tests/ path renamed on both sides.
# Files we changed on purpose (see README "Differences from 3FS") may conflict: resolve by hand, then rerun gen_paths.
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
upstream() { git -C "$SRC" show "$1" | sed -E 's/\bnamespace hf3fs\b/namespace nextfs/g; s/\bhf3fs::/nextfs::/g; s#"tests/#"test/unit/#g'; }
for f in $(git -C "$SRC" diff --no-renames --name-only "$OLD" "$NEW" -- $PATHS); do
  dst=${f/#tests\//test\/unit\/}
  if ! git -C "$SRC" cat-file -e "$NEW:$f" 2>/dev/null; then
    git rm -q --ignore-unmatch "$dst"
    continue
  fi
  : > "$TMP/base"
  if git -C "$SRC" cat-file -e "$OLD:$f" 2>/dev/null; then upstream "$OLD:$f" > "$TMP/base"; fi
  upstream "$NEW:$f" > "$TMP/new"
  mkdir -p "$(dirname "$dst")"
  [ -e "$dst" ] || cp "$TMP/base" "$dst"
  if git merge-file -L ours -L "$OLD" -L "$NEW" "$dst" "$TMP/base" "$TMP/new"; then git add "$dst"; else echo "CONFLICT: $dst"; fi
done
echo "$NEW" > UPSTREAM_COMMIT
python3 scripts/gen_paths.py "$SRC" | diff - scripts/paths.txt || echo "NOTE: upstream include closure changed, review the diff above and update paths.txt"
python3 scripts/check_deps.py
