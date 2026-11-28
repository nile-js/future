# Persistence

**Category:** Guide

Keep actor state in a local database so a named actor can resume after a restart

## Intent

Most actors keep state in memory and lose it when they stop. Some actors need to
remember a counter, a cursor, or workflow progress. Actor state attaches to the
actor's address and survives a restart when a store is configured.

## Setup

```typescript
import { createStore, createSupervisor } from "@nilejs/future";

const store = createStore({ path: "./future.db" });
const supervisor = createSupervisor({ node: "a", store });
```

The store belongs to you. The supervisor never closes it. Close it yourself when
the process ends.

## Reading and writing state

```typescript
const counter = supervisor.spawn(async (self, msg, ctx) => {
  const current = (await ctx.state.get("count")) as number | undefined ?? 0;
  const next = current + 1;
  await ctx.state.set("count", next);
  self.emit("count", { count: next });
}, { name: "counter" });
```

| Method | Result |
|---|---|
| `ctx.state.get(key)` | `Promise<Result<unknown, ActorErrorCode>>`; value is `undefined` when absent |
| `ctx.state.set(key, value)` | `Promise<Result<void, ActorErrorCode>>` |
| `ctx.state.delete(key)` | `Promise<Result<void, ActorErrorCode>>`; succeeds when the key is absent |
| `ctx.state.keys()` | `Promise<Result<readonly string[], ActorErrorCode>>` |

## Scoping and recovery

State is scoped by the actor's address: cluster, node, and actor name. A named
actor reads the same values after a supervised restart or after a new supervisor
with the same store, node, and name starts.

- Named actors recover their state.
- Unnamed actors use their instance identifier, which changes on restart, so they start with no state.
- Two named actors on different nodes have separate state.

## Value rules

- Values must be JSON.
- A value which cannot be serialized returns `delivery_failed`.
- Missing values return `Ok(undefined)`, not an error.

## Failure modes

| Code | Meaning |
|---|---|
| `store_unavailable` | The supervisor has no store |
| `delivery_failed` | The value is not JSON, or the database write failed |
| `actor_terminated` | The actor stopped before the state operation ran |

## Constraints

- Persistence is opt-in. Without `store`, state calls return `store_unavailable`.
- The store is local to one runtime. It does not replicate across nodes.
- The store keeps key and value pairs. Actor memory is not captured automatically.
- Recovery restores state, not running tasks or in-flight messages.

## Non-goals

- Event sourcing
- Replaying arbitrary closures
- Automatic persistence of every actor
- A shared database across nodes

## See Also

- [Tasks](./tasks.md)
- [Scheduling](./scheduling.md)
- [Supervision](./supervision.md)
