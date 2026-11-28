# Fan-out and Reduction

**Category:** Guide

Run one request across many actors, collect the outcomes, and reduce them where
you started

## Intent

A single actor often cannot carry a whole workload. Fan-out sends the same kind
of request to several actor handles, keeps each result or failure, and lets the
originator combine the successes. It is built on `request`, so cluster rules and
timeouts apply to every target.

## Running a fan-out

```typescript
const report = await supervisor.fanOut(workers, "work", {
  dataFor: (_target, index) => ({ shard: index }),
  timeoutMs: 5000,
  concurrency: 4,
  reduce: (replies) => replies.reduce(
    (sum, reply) => sum + (reply.data as { n: number }).n,
    0,
  ),
});

report.fulfilled; // number of successes
report.failed;    // number of failures
report.results;   // one entry per target, in input order
report.reduced;   // reducer output, when at least one target succeeded
```

Inside a callback, use `ctx.fanOut` with the same arguments.

## Payloads

- `data` is one value shared by every target.
- `dataFor(target, index)` builds a value per target.
- Both run at the originator. They do not cross the network.

## Results and reduction

Each `results` entry has:

```typescript
type FanOutEntry = {
  index: number;
  ok: boolean;
  reply?: Message;
  error?: ActorError;
};
```

`index` is the target's position in the input list. Failures carry the same error
codes as `request`.

`reduce` receives successful replies in input order. It runs only when at least
one target succeeded. If the reducer throws, the report contains `reduceError`
and no `reduced` value.

## Concurrency and failures

- `concurrency` limits how many requests run at once. It defaults to the number of targets and must be a positive integer.
- One target failing does not fail the fan-out. The report records the outcome.
- Invalid concurrency throws before any request is sent.
- No automatic retries, no resend of failed targets, and no offline queue.

## Remote targets

Targets can be local, worker, or remote actors. Each call is a normal request, so
a target in another cluster or without a peer returns a typed error in its entry.
See [Request and Response](./request-response.md).

## Non-goals

- Choosing targets by capability or load
- Streaming results as they arrive
- Distributed reduction outside the originator

## See Also

- [Request and Response](./request-response.md)
- [Addressing](./addressing.md)
- [Clusters and Transport](./transport.md)
