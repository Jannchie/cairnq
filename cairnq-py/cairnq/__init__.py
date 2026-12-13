"""CairnQ — SQLite-first, cross-language, storage-centered durable task runtime."""

from __future__ import annotations

from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _pkg_version

from ._presence import WorkerInfo
from .client import CairnQ
from .context import TaskContext
from .store.pg_executor import ListenUnavailable, PgExecutor, PgSession
from .store.pg_pool import create_pool_executor
from .errors import (
    AlreadyExists,
    AlreadySettled,
    CairnQError,
    LostLease,
    ProtocolVersionMismatch,
    SchemaMismatch,
    UnsupportedBackend,
    QueueFull,
    SerializationError,
    StoreClosed,
    TaskCanceled,
    TaskError,
    TaskFailed,
    TaskTimeout,
)
from .models import (
    STATUSES,
    ErrorEnvelope,
    Task,
    TaskDef,
    TaskRef,
    TaskStatus,
    is_terminal_status,
)
from .retention import Retention, RetentionRule
from .store import Conflict, PostgresStore, SQLiteStore, TaskStore
from .sync_context import SyncTaskContext
from .worker import Worker

# Read from the installed package metadata rather than repeated here: the version
# lives in pyproject.toml alone, so a release bump can't leave this behind.
try:
    __version__ = _pkg_version("cairnq")
except PackageNotFoundError:  # source tree without an install
    __version__ = "0.0.0.dev0"

__all__ = [
    "CairnQ",
    "Worker",
    "WorkerInfo",
    "TaskContext",
    "SyncTaskContext",
    "Task",
    "TaskDef",
    "TaskRef",
    "ErrorEnvelope",
    "TaskStatus",
    "STATUSES",
    "is_terminal_status",
    "Conflict",
    "Retention",
    "RetentionRule",
    "TaskStore",
    "SQLiteStore",
    "PostgresStore",
    "CairnQError",
    "AlreadyExists",
    "AlreadySettled",
    "QueueFull",
    "TaskTimeout",
    "TaskFailed",
    "TaskCanceled",
    "TaskError",
    "LostLease",
    "ProtocolVersionMismatch",
    "SchemaMismatch",
    "UnsupportedBackend",
    "create_pool_executor",
    "ListenUnavailable",
    "PgSession",
    "PgExecutor",
    "SerializationError",
    "StoreClosed",
]
