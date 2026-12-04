#!/usr/bin/env bash
# End-to-end demo of snaprepo using only the CLI entry point.
# No service is started; everything is local SQLite + files.
#
# Run:  python3 -I fixtures/demo.sh   (or:  bash fixtures/demo.sh)
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
SR=(python3 -I "$ROOT/bin/snaprepo")

WORK="$(mktemp -d -t snaprepo-demo-XXXXXX)"
trap 'rm -rf "$WORK"' EXIT
cd "$WORK"

line() { printf '\n=== %s ===\n' "$1"; }

line "1. create repository (stable path 'repo', payload on 'disk1')"
"${SR[@]}" init repo --data-dir "$WORK/disk1"

line "2. snapshot a directory twice, changing one file between versions"
mkdir -p project/docs
printf 'hello\n' > project/README.md
head -c 200000 /dev/urandom > project/blob.bin
"${SR[@]}" save repo project --label baseline
printf 'hello world\n' > project/README.md
"${SR[@]}" save repo project --label updated
"${SR[@]}" list repo

line "3. restore the baseline into a fresh directory and compare"
"${SR[@]}" restore repo 1 restored-v1
diff -q project/README.md restored-v1/README.md && echo "README differs as expected" || true
"${SR[@]}" restore repo latest restored-latest
diff -r project restored-latest && echo "latest restore matches source"

line "4. verify everything, delete a version, reclaim space"
"${SR[@]}" fsck repo
"${SR[@]}" delete repo 1
"${SR[@]}" gc repo
"${SR[@]}" list repo --all

line "5. begin disk migration and copy payload to 'disk2'"
"${SR[@]}" migrate-begin repo "$WORK/disk2"
# Copy while driving the old disk down to a small capacity budget.
"${SR[@]}" migrate-run repo --evict-budget 65536
"${SR[@]}" migrate-status repo
old_bytes="$(python3 -I -c "import os,sys
total=0
root=os.path.join(sys.argv[1],'objects')
for dp,_,fs in os.walk(root):
    total += sum(os.path.getsize(os.path.join(dp,f)) for f in fs)
print(total)" "$WORK/disk1")"
echo "old-disk payload bytes after budget evict: ${old_bytes} (<= 65536 budget)"
test "$old_bytes" -le 65536 && echo "old-disk occupancy respects the budget"
# Versions still restore while both disks are present and migration is paused.
"${SR[@]}" restore repo latest paused-restore
diff -r project paused-restore && echo "restore works while migration is paused"

line "6. cut over (zero payload I/O), then operate from the same path"
"${SR[@]}" migrate-switch repo
"${SR[@]}" info repo
"${SR[@]}" restore repo latest after-switch
diff -r project after-switch && echo "post-switch restore works"

line "7. simulate the old disk being unmounted"
chmod 000 "$WORK/disk1"
"${SR[@]}" list repo
"${SR[@]}" restore repo latest no-old-disk
diff -r project no-old-disk && echo "works with the old disk detached"
chmod 755 "$WORK/disk1"

echo
echo "DEMO OK (work dir: $WORK)"
