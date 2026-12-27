# Eventfold

> Deterministic event stream state projection, snapshot isolation, and replay audit engine.

Eventfold is a zero-dependency Python 3.12 library for high-assurance event-sourcing, state projection, and replay validation. It provides deterministic state reduction from event streams, out-of-order gap detection, invariant policy enforcement, state snapshot isolation, and comprehensive audit diagnostics.

## Key Features

- **Event Stream Validation**: Monotonic sequence enforcement, duplicate detection, and missing event gap auditing.
- **State Projection Engine**: Pure state reduction with type-checked handler registration.
- **Invariant Policy Enforcement**: Define state integrity rules executed after each event transition or batch application.
- **Snapshot Isolation & Fast-Forward**: Capture state snapshots at safe sequence checkpoints and restore state with remaining tail events.
- **Audit Diagnostics**: Generate structured audit reports detailing stream integrity, applied transitions, and invariant checks.

## Quickstart

```python
from eventfold import Event, EventStream, Projector, SnapshotManager

# Define initial state
initial_state = {"balance": 0, "status": "active"}

# Create a projector with registered state reducers
projector = Projector(initial_state=initial_state)

@projector.register("ACCOUNT_DEPOSITED")
def on_deposit(state, payload):
    state["balance"] += payload["amount"]
    return state

@projector.register("ACCOUNT_WITHDRAWN")
def on_withdraw(state, payload):
    state["balance"] -= payload["amount"]
    return state

# Add invariant check
projector.add_invariant("non_negative", lambda state: state["balance"] >= 0)

# Build event stream
stream = EventStream(stream_id="acc_101")
stream.append(Event(event_type="ACCOUNT_DEPOSITED", sequence=1, payload={"amount": 100}))
stream.append(Event(event_type="ACCOUNT_WITHDRAWN", sequence=2, payload={"amount": 30}))

# Project current state
result = projector.project(stream)
print(result.state)        # {'balance': 70, 'status': 'active'}
print(result.is_valid)     # True
```

## Running Tests

Execute tests with python unittest discovery:
```bash
python -m unittest discover -v
```
