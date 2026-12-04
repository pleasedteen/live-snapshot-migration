"""Command line entry point: ``python -m snaprepo ...``"""

from __future__ import annotations

import argparse
import json
import sys
import time

from .errors import (
    CorruptionError,
    MigrationBlockedError,
    SnapRepoError,
)
from .repository import create, open_repo


def _print(payload) -> None:
    print(json.dumps(payload, indent=2, ensure_ascii=False, sort_keys=True))


def _fmt_version(ver: dict) -> str:
    when = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ver["created_at"]))
    state = "DELETED" if ver["deleted"] else "live"
    label = f" label={ver['label']!r}" if ver["label"] else ""
    return (f"  v{ver['id']:<3} {state:<7} {when} "
            f"files={ver['num_files']:<4} size={ver['total_size']}{label}")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="python -m snaprepo",
        description="Local content-addressed directory snapshot repository.",
    )
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("init", help="create a repository")
    s.add_argument("repo")
    s.add_argument("--data-dir", help="place payload data in this directory "
                                      "(e.g. a mount point on another disk)")

    s = sub.add_parser("save", help="store a directory as a new version")
    s.add_argument("repo")
    s.add_argument("directory")
    s.add_argument("--label")

    s = sub.add_parser("list", help="list versions")
    s.add_argument("repo")
    s.add_argument("--all", action="store_true", help="include deleted versions")
    s.add_argument("--json", action="store_true")

    s = sub.add_parser("restore", help="restore a version into a directory")
    s.add_argument("repo")
    s.add_argument("version", help="version id or 'latest'")
    s.add_argument("target")

    s = sub.add_parser("delete", help="delete a version")
    s.add_argument("repo")
    s.add_argument("version")

    s = sub.add_parser("gc", help="reclaim payload used by no live version")
    s.add_argument("repo")

    s = sub.add_parser("fsck", help="verify all referenced payload")
    s.add_argument("repo")

    s = sub.add_parser("migrate-begin", help="begin migration to a new data dir")
    s.add_argument("repo")
    s.add_argument("new_data_dir")

    s = sub.add_parser("migrate-sync", help="run one migration copy wave")
    s.add_argument("repo")

    s = sub.add_parser("migrate-run", help="copy until the new disk is caught up")
    s.add_argument("repo")
    s.add_argument("--evict-budget", type=int, metavar="BYTES",
                   help="after each wave, release old-disk space until its "
                        "object occupancy is at most this many bytes")

    s = sub.add_parser("migrate-evict",
                       help="release old-disk space already verified on the new disk")
    s.add_argument("repo")
    s.add_argument("--budget", type=int, metavar="BYTES",
                   help="stop once old-disk object occupancy is at most BYTES")

    s = sub.add_parser("migrate-status", help="show migration progress")
    s.add_argument("repo")

    s = sub.add_parser("migrate-switch", help="cut over to the new disk")
    s.add_argument("repo")

    s = sub.add_parser("info", help="show repository storage information")
    s.add_argument("repo")
    return p


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.cmd == "init":
            repo = create(args.repo, data_dir=args.data_dir)
            _print({"created": args.repo, "data_dir": repo.data_dir,
                    "store_id": repo.store.store_id})
            return 0

        repo = open_repo(args.repo)

        if args.cmd == "save":
            ver = repo.save(args.directory, label=args.label)
            _print({"saved": ver})
        elif args.cmd == "list":
            versions = repo.list_versions(include_deleted=args.all)
            if args.json:
                _print(versions)
            else:
                print(f"versions in {args.repo}:")
                for ver in versions:
                    print(_fmt_version(ver))
                if not versions:
                    print("  (none)")
        elif args.cmd == "restore":
            ver = repo.restore(args.version, args.target)
            _print({"restored": ver, "target": args.target})
        elif args.cmd == "delete":
            ver = repo.delete_version(args.version)
            _print({"deleted": ver})
        elif args.cmd == "gc":
            _print({"gc": repo.gc()})
        elif args.cmd == "fsck":
            _print({"fsck": repo.fsck()})
        elif args.cmd == "info":
            conn = repo._connect()
            try:
                n_live = conn.execute(
                    "SELECT COUNT(*) AS n FROM versions WHERE deleted = 0"
                ).fetchone()["n"]
                n_chunks = conn.execute("SELECT COUNT(*) AS n FROM chunks").fetchone()["n"]
            finally:
                conn.close()
            _print({
                "root": repo.root,
                "data_dir": repo.data_dir,
                "store_id": repo.store.store_id,
                "live_versions": n_live,
                "live_chunks": n_chunks,
                "store_bytes": repo.store.reclaimed_space(),
            })
        elif args.cmd == "migrate-begin":
            _print({"migration": repo.migration().begin(args.new_data_dir)})
        elif args.cmd == "migrate-sync":
            _print({"wave": repo.migration().sync_once()})
        elif args.cmd == "migrate-run":
            _print({"migration": repo.migration().run(
                evict_budget=args.evict_budget)})
        elif args.cmd == "migrate-evict":
            _print({"eviction": repo.migration().evict(
                budget_bytes=args.budget)})
        elif args.cmd == "migrate-status":
            _print({"migration": repo.migration().status()})
        elif args.cmd == "migrate-switch":
            _print({"switch": repo.migration().switch()})
        return 0
    except CorruptionError as exc:
        print(f"error: {exc}", file=sys.stderr)
        for name in exc.affected:
            print(f"  affected: {name}", file=sys.stderr)
        return 2
    except MigrationBlockedError as exc:
        print(f"error: {exc}", file=sys.stderr)
        for vid in exc.affected_versions:
            print(f"  affected version: v{vid}", file=sys.stderr)
        return 3
    except SnapRepoError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    except (FileNotFoundError, FileExistsError, NotADirectoryError,
            ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
