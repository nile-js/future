# Fan-out

Dispatch one message across many actors with bounded concurrency and per-target delivery reporting

## Running a fan-out

Use `supervisor.fanOut(targets, msg, data?, options?)` from the main thread, or `ctx.fanOut(targets, msg, data?, options?)` inside an actor:

```typescript
const report = await supervisor.fanOut(workers, "work", undefined, {
  dataFor: (_target, index) => ({ shard: index }),
  concurrency: 4,
});

report.fulfilled; // number of targets which accepted the message
report.failed;    // number of targets which failed delivery
report.results;   // one entry per target, in input order
```

If every target receives the same payload, pass it as `data` and omit `dataFor`:

```typescript
const report = await supervisor.fanOut(workers, "refresh", { version: 3 }, {
  concurrency: 2,
});
```

## Collecting results reactively

Each target receives the message with `msg.from` set to the originator. Workers send results back with `self.send(msg.from, "work-done", payload)` or publish to subscribers with `self.send("work-done", payload)`.

## Report shape

`fanOut` never rejects when individual targets fail. Every target gets an entry in input order:

```typescript
type FanOutEntry = {
  readonly index: number;
  readonly ok: boolean;
  readonly error?: FutureError;
};

type FanOutReport = {
  readonly results: readonly FanOutEntry[];
  readonly fulfilled: number;
  readonly failed: number;
};
```

Failed entries carry the same `FutureError` (`category` and `message`) returned by `send`.

## Concurrency and validation

- `concurrency` limits how many dispatches run at once. It defaults to `to.length` and must be a positive integer.
- An invalid `concurrency` throws before any message is dispatched.
- Passing an empty `to` array resolves immediately with `{ results: [], fulfilled: 0, failed: 0 }`.
- One failing target never cancels delivery to the remaining targets.

## Remote targets

`to` accepts a mix of local handles and remote addresses. Each dispatch obeys the same cluster and transport rules as `send`: a target in another cluster or on an unconfigured peer records its failure in `report.results`.

## See Also

- [Messaging](./messaging.md)
- [Addressing](./addressing.md)
- [Clusters and Transport](./transport.md)
