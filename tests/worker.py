"""Subprocess worker for concurrency and forced-kill tests.

Runs entirely in isolated mode (``python -I``) and only receives paths as
arguments.  Commands print a JSON line on success; kill points use
``os._exit`` so no ``finally``/atexit cleanup masks the crash.
"""

import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from snaprepo import open_repo  # noqa: E402


def _emit(payload):
    print(json.dumps(payload, sort_keys=True))


def main():
    args = sys.argv[1:]
    cmd = args[0]

    if cmd == "save":
        repo, directory, label, marker = args[1], args[2], args[3], args[4]
        # The marker lets tests schedule kills at a deterministic moment.
        if marker and os.path.exists(marker):
            os._exit(9)
        ver = open_repo(repo).save(directory, label=label)
        _emit({"ok": True, "version": ver["id"]})

    elif cmd == "save-kill-midway":
        # Simulate a hard crash: open the repo, write payload to the store
        # (by saving a small tree), then kill before the caller's own save
        # transaction. Implemented by signalling via a marker file checked
        # right after payload persistence would normally occur.
        repo, directory, label, marker = args[1], args[2], args[3], args[4]
        r = open_repo(repo)
        ver = r.save(directory, label=label)
        with open(marker, "w") as fh:
            fh.write(str(ver["id"]))
        os._exit(9)  # hard kill *after* a fully committed save

    elif cmd == "restore":
        repo, version, target = args[1], args[2], args[3]
        ver = open_repo(repo).restore(version, target)
        _emit({"ok": True, "version": ver["id"]})

    elif cmd == "gc":
        repo = args[1]
        _emit({"ok": True, "gc": open_repo(repo).gc()})

    elif cmd == "delete":
        repo, version = args[1], args[2]
        open_repo(repo).delete_version(version)
        _emit({"ok": True})

    elif cmd == "migrate-switch-gate":
        # Drive a switch and block at a precise phase, holding whatever
        # lock the switch holds there:
        #   before_final_sync / before_symlink_swap / after_symlink_swap
        # mode="exit" hard-kills the process at the phase (os._exit, so no
        # finally/atexit runs); mode="continue" blocks until the test
        # creates ``release_gate`` and then lets the switch finish.
        repo, phase, gate, release_gate, mode = args[1:6]

        def _gate(name):
            if name != phase:
                return
            with open(gate, "w") as fh:
                fh.write(name + "\n")
            if mode == "exit":
                os._exit(9)
            import time as _time
            deadline = _time.monotonic() + 60.0
            while not os.path.exists(release_gate):
                if _time.monotonic() > deadline:
                    raise TimeoutError("release gate never appeared")
                _time.sleep(0.02)

        result = open_repo(repo).migration().switch(
            before_final_sync=lambda: _gate("before_final_sync"),
            before_symlink_swap=lambda: _gate("before_symlink_swap"),
            after_symlink_swap=lambda: _gate("after_symlink_swap"),
        )
        _emit({"ok": True, "switch": result})

    elif cmd == "migrate-sync":
        repo = args[1]
        _emit({"ok": True, "wave": open_repo(repo).migration().sync_once()})

    elif cmd == "migrate-run":
        repo = args[1]
        _emit({"ok": True, "run": open_repo(repo).migration().run()})

    elif cmd == "migrate-switch":
        repo = args[1]
        kill_at = args[2] if len(args) > 2 else ""

        def _kill_before_sync():
            if kill_at == "before_final_sync":
                os._exit(9)

        def _kill_before_swap():
            if kill_at == "before_symlink_swap":
                os._exit(9)

        result = open_repo(repo).migration().switch(
            before_final_sync=_kill_before_sync,
            before_symlink_swap=_kill_before_swap,
        )
        _emit({"ok": True, "switch": result})

    elif cmd == "ping":
        _emit({"ok": True, "pid": os.getpid()})

    else:
        print(f"unknown worker command: {cmd}", file=sys.stderr)
        sys.exit(64)


if __name__ == "__main__":
    main()
