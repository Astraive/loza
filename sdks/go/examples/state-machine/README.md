# Event State Machine Example

This example demonstrates the LOZA event state machine and lifecycle management.

## Overview

The LOZA SDK implements a strict event lifecycle state machine with the following states:

- **created**: Initial state when event is created
- **active**: Event is being enriched with data
- **finished**: Event has been marked complete
- **emitting**: Event is being sent to collector (transient)
- **emitted**: Logger marks the event emitted after sync acceptance, when `cfg.Sinks` is empty (even if a fallback is set), after accepted async enqueue, or after sampling out. Fallback is attempted only after a configured primary sink fails.
- **validation_failed**: Event failed schema validation
- **delivery_failed**: At least one primary sink was configured and all configured primary sinks failed; any fallback attempted after a primary failure also failed; async enqueue failed or was rejected; or size-limit policy dropped an oversized event. With empty `cfg.Sinks`, the logger marks it `emitted` even if a fallback is set.

## Running the Example

```bash
cd examples/state-machine
go run main.go
```

## What This Example Demonstrates

### 1. Complete Event Lifecycle

Shows the happy path through all states:
- Create event (created)
- Enrich with data (active)
- Set fields (active)
- Finish event (finished)
- Emit event (emitted)

### 2. Error Handling

Demonstrates error event lifecycle:
- Create event
- Enrich with data
- Finish with error
- Emit error event

### 3. Invalid State Transitions

Shows what happens when you try invalid operations:
- Modifying an emitted event (fails with EventClosedError)
- Finishing an emitted event (fails with EventClosedError)
- Repeating `Emit()` after the event reaches `emitted` is idempotent (returns nil; no duplicate event)

### 4. Array Field Operations

Demonstrates the Add method for array fields:
- Adding items to an array
- Creating arrays on-the-fly
- Multiple array fields

### 5. State Observability

Prints the full state progression of an event as it moves through its lifecycle:
- created → active → active → finished → emitted

## Key Concepts

### State Transitions

Valid transitions follow this order:
```
created → active → finished → emitting → emitted
```

### Methods and State Changes

- `StartEvent()`: Creates event in `created` state
- `Enrich()`, `Set()`, `Add()`: Transition to `active` state
- `Finish()`, `FinishError()`: Transition to `finished` state
- `Emit()`: Transitions through `emitting` to a terminal outcome (`emitted`, `validation_failed`, or `delivery_failed`)

### Error Types

- `EventClosedError`: Returned when an emit sees `emitting`, `delivery_failed`, or `validation_failed`, or when modifying a terminal event. Calling `Emit()` again after failure does not retry the same event; sink or pipeline retry behavior is separate.
- `DuplicateEmitError`: The internal `beginEmit()` guard rejects an already-emitted event.
  Calls begun after the event reaches `emitted` return nil. Concurrent calls that
  both pass the initial state check can receive `EventClosedError` for `emitting`,
  `delivery_failed`, or `validation_failed`, or `DuplicateEmitError` if the first
  call has reached `emitted`. Calls whose check sees either failure state also
  return `EventClosedError`.
- `EventAlreadyFinishedError`: Returned when trying to finish an already-finished event

## Expected Output

```
=== LOZA Event State Machine Demo ===

Example 1: Complete Event Lifecycle
1. Initial state: created
2. After Enrich: active
3. After Set: active
4. After Finish: finished
5. After Emit: emitted

Example 2: Error Handling
1. Initial state: created
2. After Enrich: active
3. After FinishError: finished
4. After Emit: emitted

Example 3: Invalid State Transitions
Event state: emitted

Attempting to modify emitted event:
✗ Cannot modify: Event <id> is in state emitted

Attempting to finish emitted event:
✗ Cannot finish: Event <id> is in state emitted

Attempting to emit again:
✓ Repeated Emit returned nil; no duplicate event

Example 4: Array Field Operations
Initial state: created

Adding items to cart:
  Added ITEM-001
  Added ITEM-002
  Added ITEM-003

Cart items: [ITEM-001 ITEM-002 ITEM-003]

Adding tags:
Tags: [priority express-shipping]

State after Add operations: active
Final state: emitted

Example 5: State Observability
State progression:
  1. created
  2. active
  3. active
  4. finished
  5. emitted
```

## Related Documentation

- [State Machine Documentation](../../docs/state-machine.md)
- [Event Lifecycle Documentation](../../docs/event-lifecycle.md)
- [Public API Documentation](../../docs/public-api.md)
