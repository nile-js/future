# Supervision

Restart crashed actors with backoff, group related workers, link lifecycles, and watch for failures

## Supervision strategies

When an actor crashes unexpectedly, its supervision group applies one of three strategies:

- **`one-for-one` (default):** restart only the failed actor; other actors in the group keep running.
- **`one-for-all`:** restart every actor in the group.
- **`rest-for-one`:** restart the failed actor and every actor spawned after it in the same group.

```typescript
const group = supervisor.createGroup({
  strategy: "rest-for-one",
  retry: { max: 3, backoff: "exponential", delayMs: 100 },
});
```

## Groups

Every supervisor has an implicit root group for actors spawned with `supervisor.spawn()`. Create dedicated groups with `supervisor.createGroup()` to isolate supervision policies or share a cluster binding:

```typescript
const pipeline = supervisor.createGroup({
  strategy: "one-for-one",
  retry: { max: 5, backoff: "exponential", delayMs: 1000 },
});

const stage = pipeline.spawn(handler, { name: "stage-1" });
pipeline.stopAll();
```

A named actor keeps its address across a supervised restart.

## Auto-restart and backoff

Configure restart budgets with `retry`:

- `retry.max`: maximum restart attempts before stopping the whole group.
- `retry.backoff`: `"exponential"`, `"linear"`, or `"fixed"`.
- `retry.delayMs`: base delay in milliseconds (defaults to `100`).

When the retry budget runs out, every actor in the group stops. Without `retry`, actors restart without a budget cap.

## Linking

Linking ties two actors together symmetrically. When either actor stops, the other stops immediately, cascading through the link graph:

```typescript
// Inside an actor body
ctx.link(child);

// On the main thread
actorA.link(actorB);
```

## Monitoring

Monitoring is one-way. The monitor receives a `DOWN` message when the watched actor stops, while the monitor stays alive:

```typescript
// Inside an actor body
ctx.monitor(child);
ctx.monitor(childAddress);

// On the main thread
watcher.monitor(worker);
watcher.monitor(worker.address);
```

`link`, `monitor`, and `supervisor.stop` accept either an `ActorRef` or an `ActorAddress`.

Handle `DOWN` with `on("msg", ...)`:

```typescript
type DownNotice = { readonly address: ActorAddress; readonly reason: string };

watcher.on("msg", (msg) => {
  match(msg, {
    DOWN: (m) => {
      const { address, reason } = m.data as DownNotice;
      println(`Actor ${address.node}/${address.actor} stopped: ${reason}`);
    },
    _: (m) => println("unknown message:", m.msg),
  });
});
```

## Child actors

An actor can spawn child actors with `ctx.spawn(source)` (inline callback, stringified source, or `{ file }`). Children inherit the parent's cluster binding:

```typescript
type TaskPayload = { readonly value: number };

const child = await ctx.spawn(async (selfChild, msgChild, ctxChild) => {
  ctxChild.match(msgChild, {
    task: (m) => {
      const { value } = m.data as TaskPayload;
      selfChild.send("done", { value: value * 2 });
    },
    _: (m) => selfChild.send("error", { reason: `unknown message: ${m.msg}` }),
  });
});

child.receive("task", { value: 21 });
```

Inside a worker, the returned child handle supports `receive()`, `stop()`, `link()`, and `monitor()`. Calling main-thread-only methods (`on()`, `read()`, `release()`, `use()`) on a worker-held child handle throws.

## Stopping actors

Stop an actor from any side:

```typescript
actor.stop();                  // Main thread via handle
ctx.stop();                    // Inside the actor itself
supervisor.stop(actor.id);     // Supervisor by ID or address
group.stopAll();               // Every actor in a group
await supervisor.shutdown();   // Whole supervisor and all resource release hooks
```

When an actor stops, we perform cleanup in order:

1. End the worker thread immediately (pending async work is abandoned).
2. Reclaim shared memory boxes owned or read by the actor.
3. Discard pending inbox messages and queued writes from the actor.
4. Stop any linked actors.
5. Deliver a `DOWN` message to all monitors.
6. Apply the group's restart strategy if the stop was caused by a crash.

## See Also

- [Architecture](./architecture.md)
- [Addressing](./addressing.md)
- [Tasks](./tasks.md)
- [Shared Memory](./shared-memory.md)
