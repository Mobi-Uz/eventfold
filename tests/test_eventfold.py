"""Comprehensive tests for Eventfold core functionality."""

import os
import sys
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src")))

from eventfold import (
    Event,
    EventStream,
    InvariantViolationError,
    ProjectionResult,
    Projector,
    Snapshot,
    SnapshotManager,
    StreamValidationError,
)


class TestEventAndStream(unittest.TestCase):
    def test_event_creation(self):
        event = Event(event_type="USER_REGISTERED", sequence=1, payload={"user": "alice"})
        self.assertEqual(event.event_type, "USER_REGISTERED")
        self.assertEqual(event.sequence, 1)
        self.assertEqual(event.payload["user"], "alice")

    def test_invalid_event_validation(self):
        with self.assertRaises(ValueError):
            Event(event_type="", sequence=1)
        with self.assertRaises(ValueError):
            Event(event_type="TEST", sequence=0)

    def test_stream_sequence_validation(self):
        stream = EventStream(stream_id="stream_1")
        stream.append(Event(event_type="STEP_1", sequence=1))
        stream.append(Event(event_type="STEP_2", sequence=2))

        report = stream.validate_sequence(strict=True)
        self.assertTrue(report["valid"])
        self.assertEqual(report["total_events"], 2)

    def test_stream_gap_and_duplicate_detection(self):
        stream = EventStream(stream_id="stream_2")
        stream.append(Event(event_type="STEP_1", sequence=1))
        stream.append(Event(event_type="STEP_1_DUP", sequence=1))
        stream.append(Event(event_type="STEP_3", sequence=3))

        report = stream.validate_sequence(strict=False)
        self.assertFalse(report["valid"])
        self.assertEqual(report["duplicates"], [1])
        self.assertEqual(report["gaps"], [2])

        with self.assertRaises(StreamValidationError):
            stream.validate_sequence(strict=True)

    def test_stream_id_mismatch(self):
        stream = EventStream(stream_id="acc_1")
        stream.append(Event(event_type="INIT", sequence=1, stream_id="acc_1"))
        with self.assertRaises(StreamValidationError):
            stream.append(Event(event_type="INIT", sequence=2, stream_id="acc_2"))


class TestProjector(unittest.TestCase):
    def setUp(self):
        self.projector = Projector(initial_state={"balance": 100, "status": "active"})

        @self.projector.register("DEPOSIT")
        def handle_deposit(state, payload):
            state["balance"] += payload["amount"]
            return state

        @self.projector.register("WITHDRAW")
        def handle_withdraw(state, payload):
            state["balance"] -= payload["amount"]
            return state

    def test_projection_execution(self):
        stream = EventStream(stream_id="wallet_1")
        stream.append(Event(event_type="DEPOSIT", sequence=1, payload={"amount": 50}))
        stream.append(Event(event_type="WITHDRAW", sequence=2, payload={"amount": 30}))

        result = self.projector.project(stream)
        self.assertTrue(result.is_valid)
        self.assertEqual(result.state["balance"], 120)
        self.assertEqual(result.events_processed, 2)
        self.assertEqual(result.last_sequence, 2)

    def test_invariant_enforcement(self):
        self.projector.add_invariant("min_balance", lambda s: s["balance"] >= 0)

        stream = EventStream(stream_id="wallet_2")
        stream.append(Event(event_type="WITHDRAW", sequence=1, payload={"amount": 150}))

        result = self.projector.project(stream)
        self.assertFalse(result.is_valid)
        self.assertEqual(len(result.invariant_failures), 1)

        with self.assertRaises(InvariantViolationError):
            self.projector.project(stream, raise_on_invariant_failure=True)


class TestSnapshotManager(unittest.TestCase):
    def test_snapshot_creation_and_replay(self):
        projector = Projector(initial_state={"count": 0})

        @projector.register("INC")
        def inc(state, payload):
            state["count"] += payload.get("val", 1)
            return state

        manager = SnapshotManager(projector)

        stream = EventStream(stream_id="counter_1")
        stream.append(Event(event_type="INC", sequence=1, payload={"val": 5}))
        stream.append(Event(event_type="INC", sequence=2, payload={"val": 10}))
        stream.append(Event(event_type="INC", sequence=3, payload={"val": 15}))
        stream.append(Event(event_type="INC", sequence=4, payload={"val": 20}))

        manager.create_snapshot(stream_id="counter_1", sequence=2, state={"count": 15})

        snap = manager.get_latest_snapshot("counter_1")
        self.assertIsNotNone(snap)
        self.assertEqual(snap.sequence, 2)

        result = manager.replay_from_snapshot(stream, snap)
        self.assertEqual(result.state["count"], 50)
        self.assertEqual(result.events_processed, 2)


if __name__ == "__main__":
    unittest.main()
