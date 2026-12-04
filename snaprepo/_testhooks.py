"""Test-only pause/kill hooks, driven entirely by environment variables.

Production code never sets these variables, so every hook is a no-op in
normal use.  The crash/concurrency tests spawn worker subprocesses with a
controlled environment to pause (or hard-kill via ``os._exit``) a restore
or a migration copy wave at a precise payload-read position, then inspect
the repository while the worker is parked.

Variables
---------
SNAPREPO_HOOK_PAUSE_MARKER
    Path of a marker file.  While it exists, the hook blocks.  The first
    time the hook fires it writes ``SNAPREPO_HOOK_PROGRESS`` (if set), so
    a test can wait until the worker has reached the hook point.
SNAPREPO_HOOK_KILL_MARKER
    Path of a marker file.  When it exists at hook time, the process
    terminates immediately with ``os._exit(9)`` -- no ``finally`` blocks,
    mirroring ``SIGKILL``.
SNAPREPO_HOOK_PROGRESS
    Path touched (and written once with a counter) on every hook firing.
SNAPREPO_HOOK_PHASES
    Optional comma-separated allow-list of hook phases; hooks whose phase
    is not listed are ignored.
"""

from __future__ import annotations

import os
import time


def _enabled(phase: str) -> bool:
    phases = os.environ.get("SNAPREPO_HOOK_PHASES")
    if not phases:
        return True
    return phase in {p.strip() for p in phases.split(",") if p.strip()}


def _touch_progress() -> None:
    progress = os.environ.get("SNAPREPO_HOOK_PROGRESS")
    if not progress:
        return
    n = 0
    try:
        with open(progress, "r", encoding="utf-8") as fh:
            n = int(fh.read().strip() or "0")
    except (FileNotFoundError, ValueError):
        n = 0
    with open(progress, "w", encoding="utf-8") as fh:
        fh.write(str(n + 1))


def hook(phase: str, digest: str = "") -> None:
    """Pause or hard-exit at a named point. No-op without configuration."""
    if not _enabled(phase):
        return
    kill_marker = os.environ.get("SNAPREPO_HOOK_KILL_MARKER")
    if kill_marker and os.path.exists(kill_marker):
        os._exit(9)
    pause_marker = os.environ.get("SNAPREPO_HOOK_PAUSE_MARKER")
    if pause_marker and os.path.exists(pause_marker):
        _touch_progress()
        # Park until the test removes the marker or drops a kill marker.
        while os.path.exists(pause_marker):
            if kill_marker and os.path.exists(kill_marker):
                os._exit(9)
            time.sleep(0.01)
        _touch_progress()
