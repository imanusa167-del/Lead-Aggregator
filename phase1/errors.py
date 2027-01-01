from __future__ import annotations

from phase0.contract import ContractError


class Phase1Error(ContractError):
    """Stable, machine-readable Phase 1 failure."""


class IntegrityError(Phase1Error):
    """An artifact, manifest, or catalog failed validation."""


class StorageError(Phase1Error):
    """A storage operation failed without changing the serving snapshot."""


class QuotaExceeded(Phase1Error):
    """The all-in allocated-byte budget would be exceeded."""

    def __init__(self, code: str, message: str):
        super().__init__(code, f"quota exceeded: {message}")


class RecoveryRequired(Phase1Error):
    """No validated serving generation is available."""


class IngestError(Phase1Error):
    """The source could not be parsed under the selected profile."""
