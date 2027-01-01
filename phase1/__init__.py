"""Phase 1 production storage slice for Lead Aggregator.

The package is deliberately independent from the legacy Flask/SQLite backend.
It exposes a small application seam that can be shadow-read before cutover.
"""

from .backup import BackupError, BackupResult, RestoreResult, create_backup, restore_backup
from .errors import Phase1Error
from .store import ImportResult, Phase1Store

__all__ = [
    "BackupError",
    "BackupResult",
    "ImportResult",
    "Phase1Error",
    "Phase1Store",
    "RestoreResult",
    "create_backup",
    "restore_backup",
]
