"""Event data structures and stream validation for Eventfold."""

import datetime
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


class StreamValidationError(Exception):
    """Raised when an event stream violates sequence or integrity rules."""
    pass


@dataclass(frozen=True)
class Event:
    """Immutable event model."""

    event_type: str
    sequence: int
    payload: Dict[str, Any] = field(default_factory=dict)
    stream_id: str = "default"
    timestamp: str = field(
        default_factory=lambda: datetime.datetime.now(datetime.timezone.utc).isoformat()
    )
    metadata: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.event_type, str) or not self.event_type.strip():
            raise ValueError("Event type must be a non-empty string.")
        if not isinstance(self.sequence, int) or self.sequence < 1:
            raise ValueError("Sequence must be a positive integer starting at 1.")


class EventStream:
    """Collection of ordered events for a given stream ID."""

    def __init__(self, stream_id: str = "default") -> None:
        self.stream_id: str = stream_id
        self._events: List[Event] = []

    def append(self, event: Event) -> None:
        """Append an event to the stream, enforcing stream ID matching."""
        if event.stream_id != self.stream_id and self.stream_id != "default":
            if len(self._events) == 0:
                self.stream_id = event.stream_id
            else:
                raise StreamValidationError(
                    f"Event stream_id '{event.stream_id}' does not match stream '{self.stream_id}'"
                )
        self._events.append(event)

    def extend(self, events: List[Event]) -> None:
        """Append multiple events."""
        for ev in events:
            self.append(ev)

    def validate_sequence(self, strict: bool = True) -> Dict[str, Any]:
        """Validate stream monotonic sequence, checking gaps and duplicates."""
        seen_seqs = set()
        duplicates = []
        gaps = []
        last_seq = 0

        for event in sorted(self._events, key=lambda e: e.sequence):
            seq = event.sequence
            if seq in seen_seqs:
                duplicates.append(seq)
            seen_seqs.add(seq)

            if last_seq > 0 and seq > last_seq + 1:
                gaps.extend(range(last_seq + 1, seq))
            last_seq = seq

        is_valid = len(duplicates) == 0 and (not strict or len(gaps) == 0)

        if strict and not is_valid:
            error_msgs = []
            if duplicates:
                error_msgs.append(f"Duplicate sequences: {duplicates}")
            if gaps:
                error_msgs.append(f"Missing sequence gaps: {gaps}")
            raise StreamValidationError(" ; ".join(error_msgs))

        return {
            "valid": is_valid,
            "total_events": len(self._events),
            "duplicates": duplicates,
            "gaps": gaps,
        }

    def __len__(self) -> int:
        return len(self._events)

    def __getitem__(self, index: int) -> Event:
        return self._events[index]

    def __iter__(self):
        return iter(self._events)
