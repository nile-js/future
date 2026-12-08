# Shared Memory

Share large local payloads across actors without copying bytes

## Two message tiers

Future provides two local communication paths:

- **Tier 1 (control):** lightweight JSON messages for signals, directed messages, tasks, and cluster traffic.
- **Tier 2 (shared memory):** zero-copy immutable payloads stored in a fixed-size memory pool inside one runtime.

Use Tier 1 for control flow and small values. Use Tier 2 for large objects, documents, binary buffers, and model outputs read by actors on the same node.

## Writing data

Call `ctx.write(msg, data, options?)` inside an actor. We infer the format from `data` automatically (`Uint8Array` writes as `"binary"`, `string` writes as `"string"`, and other values write as `"json"`):

```typescript
const written = await ctx.write("report", { rows: 10_000 }, { share: "owner" });

if (written.isErr) {
  self.send("error", { reason: written.error });
}
```

You can pass an explicit format when needed:

```typescript
const bytes = new Uint8Array([1, 2, 3, 4]);
const written = await ctx.write("frame", bytes, { type: "binary", share: "group" });
```

When every box in the pool is busy, new writes wait in order until a box becomes free.

## Reading safely with `use()`

Prefer `supervisor.use(msg, fn)`, `actor.use(msg, fn)`, `ctx.use(msg, fn)`, or `group.use(msg, fn)`. The callback receives a `ChainableReader`, and the handle is released automatically when your callback returns or throws:

```typescript
type ReportData = { readonly rows: number };

// On the main thread
actor.on("msg", (msg) => {
  match(msg, {
    report: (m) => {
      const read = actor.use(m, (reader) => reader.json() as ReportData);
      if (read.isOk) {
        println("Rows:", read.value.rows);
      }
    },
    _: () => {},
  });
});

// Inside an authorized receiving actor
const read = ctx.use(msg, (reader) => reader.binary());
```

`use()` returns a `FutureResult<R>`. If the message carries no handle or the handle has expired, it returns an `Err` with category `INVALID_INPUT` or `DELIVERY_FAILED`.

## Manual read and release

When you need manual control, call `read(msg)` followed by `release(handle)`:

```typescript
const reader = ctx.read(msg);
if (reader) {
  const json = reader.json();
  const text = reader.string();
  const bytes = reader.binary();
  ctx.release(msg.handle!);
}
```

On the main thread, `actor.read(msg)` and `actor.release(handle)` follow the same shape. `read(msg)` returns `null` when the message carries no shared memory handle or when the handle has already been recycled.

## Access control (`share`)

Control which actors receive and read a shared memory payload with `options.share`:

```typescript
type ShareConfig = "owner" | "group" | "linked" | readonly ActorId[];
```

- `"owner"` (default): only the writing actor and main-thread subscribers on its ref can read.
- `"group"`: every actor in the same supervision group can read.
- `"linked"`: every actor linked to the writer can read.
- `ActorId[]`: explicit list of actor IDs allowed to read.

```typescript
await ctx.write("private", sensitiveData, { share: "owner" });
await ctx.write("shared", teamData, { share: "group" });
await ctx.write("targeted", batchData, { share: [actorA.id, actorB.id] });
```

Unauthorized actors never receive the handle.

## Leases and automatic cleanup

Each shared memory box has a lease controlled by `timeouts.defaultLeaseMs` (and optional per-actor overrides in `timeouts.actorTimeouts`).

- Releasing a handle frees the box once every reader has released it.
- Sending messages (`self.send`) or calling `ctx.heartbeat()` extends an active actor's lease.
- If a box lease expires, we reclaim the box and stop any writer stalled mid-write.
- Each handle carries a generation epoch (`Lock = { boxIndex, epoch }`), so stale handles can never read a recycled box.

## Buffer helpers (`ctx.fmt`)

When you want explicit buffer allocation or encoding before writing:

```typescript
const buf = ctx.fmt.alloc(1024);
const u8 = ctx.fmt.alloc.u8(256);
const i32 = ctx.fmt.alloc.i32(64);
const f64 = ctx.fmt.alloc.f64(32);

const encoded = ctx.fmt.encode({ key: "value" });
const decoded = ctx.fmt.decode(encoded);
const fromText = ctx.fmt.from("hello");
```

## Constraints

- Tier 2 shared memory stays inside one runtime. Use [Data References](./data.md) for large JSON values across a cluster.
- Payloads are immutable once written.
- `ctx.write` fails with category `POOL_EXHAUSTED` or `DELIVERY_FAILED` if the payload exceeds `memory.boxSize` or the pool cannot grant a box.

## See Also

- [Messaging](./messaging.md)
- [Architecture](./architecture.md)
- [Data References](./data.md)
- [Supervision](./supervision.md)
