# Data References

**Category:** Guide

Pass a small reference in place of a large value and resolve it on demand

## Intent

Sending the same document, model output, or dataset to several actors wastes
bandwidth and memory. A data reference stores a JSON value on one node and lets
other actors fetch it by reference. The value travels once, when a reader asks
for it.

## Storing and reading

```typescript
const ref = await supervisor.data.put({ report: "..." }, { ttlMs: 60_000 });
if (ref.isErr) {
  println(ref.error, ref.raw?.message);
} else {
  const value = await supervisor.data.get(ref.value);
  if (value.isOk) println(value.value);
}
```

Inside an actor body, use `ctx.data` with the same methods. Send the reference as
message data:

```typescript
await supervisor.send(remoteActor, "use-report", { ref });
```

```typescript
useReport: async (m) => {
  const value = await ctx.data.get(m.data.ref);
  if (value.isOk) self.emit("report", { value: value.value });
},
```

## Reference shape

```typescript
type DataRef = {
  cluster: string;
  node: string;
  actor: string;
  key: string;
};
```

A reference is serializable and can travel in any message. `get` resolves it on
the node holding the value, locally or across a cluster.

## Storage limits

Set bounds in the cluster policies:

```typescript
const compute = createClusterGroup({
  name: "compute",
  transport: { type: "socket.io", listen: { port: 4700 } },
  auth: { secret: clusterSecret },
  policies: {
    dataCache: {
      maxEntries: 1000,
      ttlMs: 300_000,
      maxBytes: 1_048_576,
    },
  },
});
```

- `maxEntries` limits stored values per node. The oldest entry is removed when the limit is reached.
- `ttlMs` sets the default lifetime. `put` can override it per value.
- `maxBytes` limits one serialized value. Larger values are rejected.

## Constraints

- Data references require a supervisor cluster.
- Values are JSON. Handles from shared memory stay local.
- References are bearer tokens. Anyone holding one can read the value until it expires or is deleted.
- A reference points to one node. If the value expires or is deleted, later reads fail.

## Failure modes

| Code | Meaning |
|---|---|
| `data_not_found` | The key is missing or expired |
| `cluster_mismatch` | The reference belongs to another cluster, or the supervisor has no cluster |
| `transport_failed` | The fetch could not reach the node |
| `delivery_failed` | The value is not valid JSON or exceeds `maxBytes` |

## Non-goals

- Authorization per key
- Streaming large values
- Automatic replication between nodes

## See Also

- [Clusters and Transport](./transport.md)
- [Request and Response](./request-response.md)
- [Capabilities](./capabilities.md)
