# Persistence

Keep durable actor state in a local database so named actors resume where they left off after a restart

## Setup

Create a store and pass it to `createSupervisor`. `createStore` uses built-in `bun:sqlite` on Bun and built-in `node:sqlite` (`DatabaseSync`) on Node.js 22.5+, requiring no native compilation:

```typescript
import { createStore, createSupervisor } from "@nilejs/future";

const store = createStore("./future.db");
const supervisor = createSupervisor({ node: "a", store });
```

You own the store lifecycle. The supervisor never closes it; call `store.close()` when your process exits.

## Reading and writing state

Every `ctx.state` call returns a `FutureResult`. Check `isOk` before reading the stored value:

```typescript
const counter = supervisor.spawn(async (self, _msg, ctx) => {
  const current = await ctx.state.get("count");
  const value = current.isOk && typeof current.value === "number" ? current.value : 0;
  const next = value + 1;
  await ctx.state.set("count", next);
  self.send("count", { count: next });
}, { name: "counter" });
```

| Method | Returns |
|---|---|
| `ctx.state.get(key)` | `Promise<FutureResult<unknown>>`; `Ok(undefined)` when the key is absent |
| `ctx.state.set(key, value)` | `Promise<FutureResult<void>>` |
| `ctx.state.delete(key)` | `Promise<FutureResult<void>>`; succeeds even when the key is absent |
| `ctx.state.keys()` | `Promise<FutureResult<readonly string[]>>` |

## Scoping and recovery

State is scoped by the actor's address: cluster, node, and actor name.

- Named actors recover their stored values after a supervised restart or when a new supervisor starts with the same store, node, and name.
- Unnamed actors receive a new generated ID on restart, so they start fresh.
- Two named actors on different nodes keep separate state.

## Value rules

- Stored values must be JSON-serializable.
- Non-JSON values fail with category `DELIVERY_FAILED`.
- Missing keys return `Ok(undefined)`.

## Error categories

| Category | Meaning |
|---|---|
| `STORE_UNAVAILABLE` | No store is configured on the supervisor |
| `DELIVERY_FAILED` | The value is not valid JSON, or the database write failed |
| `ACTOR_STOPPED` | The actor stopped before the state operation ran |

## Constraints

- Persistence is opt-in; without `store`, `ctx.state` calls return `STORE_UNAVAILABLE`.
- The store is local to one runtime and does not replicate across nodes.
- Recovery restores saved key-value pairs only; running tasks and queued messages start fresh.

## See Also

- [Supervision](./supervision.md)
- [Tasks](./tasks.md)
- [Scheduling](./scheduling.md)
