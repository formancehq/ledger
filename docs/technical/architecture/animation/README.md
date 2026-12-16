# Architecture animation

This React application illustrates the write pipeline with its own
message-passing engine and tick scheduler. It does not execute the Go server or
connect to a Ledger cluster. Its queue capacities, timings, state transitions,
and displayed storage are teaching models, not deployment settings or evidence
of production behavior.

Use the [architecture overview](../overview.md) and [data flows](../data-flows.md)
for current subsystem contracts. For exact execution and durability boundaries,
follow the [FSM](../subsystems/fsm/) and
[storage](../subsystems/storage/) documentation and their source references.
