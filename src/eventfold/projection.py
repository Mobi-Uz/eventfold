"""Projection engine and invariant verification for Eventfold."""

import copy
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional
from eventfold.events import Event, EventStream, StreamValidationError


class InvariantViolationError(Exception):
    """Raised when state invariant policy fails during projection."""
    pass


@dataclass
class ProjectionResult:
    """Result summary of a state projection operation."""

    state: Dict[str, Any]
    last_sequence: int
    events_processed: int
    is_valid: bool
    invariant_failures: List[str] = field(default_factory=list)
    audit_log: List[Dict[str, Any]] = field(default_factory=list)


ReducerFunc = Callable[[Dict[str, Any], Dict[str, Any]], Dict[str, Any]]
InvariantFunc = Callable[[Dict[str, Any]], bool]


class Projector:
    """Deterministic event stream state projection engine."""

    def __init__(self, initial_state: Optional[Dict[str, Any]] = None) -> None:
        self.initial_state: Dict[str, Any] = copy.deepcopy(initial_state) if initial_state is not None else {}
        self._reducers: Dict[str, ReducerFunc] = {}
        self._invariants: Dict[str, InvariantFunc] = {}

    def register(self, event_type: str) -> Callable[[ReducerFunc], ReducerFunc]:
        """Decorator to register a handler function for an event type."""

        def decorator(func: ReducerFunc) -> ReducerFunc:
            self._reducers[event_type] = func
            return func

        return decorator

    def add_reducer(self, event_type: str, func: ReducerFunc) -> None:
        """Register a reducer function directly."""
        self._reducers[event_type] = func

    def add_invariant(self, name: str, check_func: InvariantFunc) -> None:
        """Register an invariant predicate function for post-state verification."""
        self._invariants[name] = check_func

    def project(
        self, stream: EventStream, raise_on_invariant_failure: bool = False
    ) -> ProjectionResult:
        """Apply stream events to initial state in sequence order and audit state."""
        stream.validate_sequence(strict=False)
        current_state = copy.deepcopy(self.initial_state)
        sorted_events = sorted(stream, key=lambda e: e.sequence)

        events_processed = 0
        last_seq = 0
        audit_log = []
        invariant_failures = []

        for event in sorted_events:
            handler = self._reducers.get(event.event_type)
            if handler is not None:
                new_state = handler(current_state, event.payload)
                if new_state is not None:
                    current_state = new_state

            events_processed += 1
            last_seq = event.sequence

            step_failures = []
            for inv_name, inv_func in self._invariants.items():
                try:
                    if not inv_func(current_state):
                        step_failures.append(inv_name)
                except Exception as exc:
                    step_failures.append(f"{inv_name} (error: {exc})")

            if step_failures:
                invariant_failures.extend(
                    [f"Seq {event.sequence} [{event.event_type}]: {name}" for name in step_failures]
                )

            audit_log.append({
                "sequence": event.sequence,
                "event_type": event.event_type,
                "violations": step_failures,
            })

        is_valid = len(invariant_failures) == 0

        if raise_on_invariant_failure and not is_valid:
            raise InvariantViolationError(
                f"State invariants failed: {', '.join(invariant_failures)}"
            )

        return ProjectionResult(
            state=current_state,
            last_sequence=last_seq,
            events_processed=events_processed,
            is_valid=is_valid,
            invariant_failures=invariant_failures,
            audit_log=audit_log,
        )
