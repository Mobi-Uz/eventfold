"""State snapshotting and fast-forward replay for Eventfold."""

import copy
import json
from dataclasses import dataclass
from typing import Any, Dict, Optional
from eventfold.events import EventStream
from eventfold.projection import ProjectionResult, Projector


@dataclass(frozen=True)
class Snapshot:
    """Immutable state snapshot captured at a given event sequence."""

    stream_id: str
    sequence: int
    state: Dict[str, Any]
    checksum: str = ""

    def __post_init__(self) -> None:
        if not self.checksum:
            state_json = json.dumps(self.state, sort_keys=True)
            computed = f"{len(state_json)}-{hash(state_json)}"
            object.__setattr__(self, "checksum", computed)


class SnapshotManager:
    """Manages creation, restoration, and fast-forward replay of state snapshots."""

    def __init__(self, projector: Projector) -> None:
        self.projector: Projector = projector
        self._snapshots: Dict[str, Dict[int, Snapshot]] = {}

    def create_snapshot(self, stream_id: str, sequence: int, state: Dict[str, Any]) -> Snapshot:
        """Create and store a snapshot for a specific sequence point."""
        snap = Snapshot(stream_id=stream_id, sequence=sequence, state=copy.deepcopy(state))
        if stream_id not in self._snapshots:
            self._snapshots[stream_id] = {}
        self._snapshots[stream_id][sequence] = snap
        return snap

    def get_latest_snapshot(self, stream_id: str, max_sequence: Optional[int] = None) -> Optional[Snapshot]:
        """Retrieve the latest snapshot up to max_sequence."""
        if stream_id not in self._snapshots:
            return None
        stream_snaps = self._snapshots[stream_id]
        eligible_seqs = [s for s in stream_snaps if max_sequence is None or s <= max_sequence]
        if not eligible_seqs:
            return None
        max_seq = max(eligible_seqs)
        return stream_snaps[max_seq]

    def replay_from_snapshot(
        self, stream: EventStream, snapshot: Optional[Snapshot] = None
    ) -> ProjectionResult:
        """Fast-forward project state starting from a snapshot with tail events."""
        if snapshot is None:
            snapshot = self.get_latest_snapshot(stream.stream_id)

        if snapshot is None:
            return self.projector.project(stream)

        tail_stream = EventStream(stream_id=stream.stream_id)
        for event in stream:
            if event.sequence > snapshot.sequence:
                tail_stream.append(event)

        snapshot_projector = Projector(initial_state=snapshot.state)
        snapshot_projector._reducers = self.projector._reducers
        snapshot_projector._invariants = self.projector._invariants

        result = snapshot_projector.project(tail_stream)
        if result.last_sequence == 0:
            result.last_sequence = snapshot.sequence

        return result
