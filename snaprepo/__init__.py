"""snaprepo: local, content-addressed directory snapshots with disk migration."""

from .errors import (
    CorruptionError,
    MigrationBlockedError,
    MigrationNotRunningError,
    RepoNotFoundError,
    SnapRepoError,
    VersionNotFoundError,
)
from .objectstore import CHUNK_SIZE
from .repository import SnapshotRepository, create, open_repo

__all__ = [
    "SnapshotRepository",
    "create",
    "open_repo",
    "CHUNK_SIZE",
    "SnapRepoError",
    "RepoNotFoundError",
    "VersionNotFoundError",
    "CorruptionError",
    "MigrationBlockedError",
    "MigrationNotRunningError",
]
__version__ = "1.0.0"
