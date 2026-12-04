"""Exception types for snaprepo."""


class SnapRepoError(Exception):
    """Base class for all snaprepo errors."""


class RepoNotFoundError(SnapRepoError):
    """The given path does not look like a snaprepo repository."""


class VersionNotFoundError(SnapRepoError):
    """A requested version id does not exist."""


class CorruptionError(SnapRepoError):
    """One or more payload objects failed content verification.

    ``affected`` lists human-readable names of the impacted files or
    versions, depending on the operation that raised the error.
    """

    def __init__(self, message, affected=None):
        super().__init__(message)
        self.affected = list(affected or [])


class MigrationNotRunningError(SnapRepoError):
    """No migration is in progress on this repository."""


class MigrationBlockedError(SnapRepoError):
    """Switch is blocked because retained versions have no healthy copy.

    ``affected_versions`` lists the version ids whose payload is damaged
    on the old disk and absent/health-unknown on the new disk.
    """

    def __init__(self, message, affected_versions=None):
        super().__init__(message)
        self.affected_versions = list(affected_versions or [])


class LockError(SnapRepoError):
    """A repository lock could not be acquired."""
