"""Eventfold - Deterministic event stream state projection and audit engine."""

from eventfold.events import Event, EventStream, StreamValidationError
from eventfold.projection import Projector, ProjectionResult, InvariantViolationError
from eventfold.snapshot import Snapshot, SnapshotManager

__version__ = "0.1.0"
__all__ = [
    "Event",
    "EventStream",
    "StreamValidationError",
    "Projector",
    "ProjectionResult",
    "InvariantViolationError",
    "Snapshot",
    "SnapshotManager",
]
