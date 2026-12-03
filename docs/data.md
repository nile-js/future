# Data References

Store a JSON value on one node, pass a lightweight reference in messages, and fetch it on demand

## Storing and reading

```typescript
const put = await supervisor.data.put({ report: "..." }, { ttlMs: 60_000 });
if (put.isErr) {
  println(put.category, put.error);
} else {
  const value = await supervisor.data.get(put.value);
  if (value.isOk) {
    println(value.value);
  }
}
```

Inside an actor body, use `ctx.data` with the same `put`, `get`, and `delete` methods. Pass the returned `DataRef` inside any message:

```typescript
await supervisor.send("use-report", { ref: put.value }, { to: remoteActor });
```

```typescript
type ReportRefMessage = { readonly ref: DataRef };

"use-report": async (m) => {
  const { ref } = m.data as ReportRefMessage;
  const value = await ctx.data.get(ref);
  if (value.isOk) {
    self.send("report", { value: value.value });
  }
},
```

## Reference shape

```typescript
type DataRef = {
  readonly cluster: string;
  readonly node: string;
  readonly actor: string;
  readonly key: string;
};
```

A reference is serializable and resolves locally or across a cluster when you call `get(ref)`.

## Storage limits

Configure cache bounds in your cluster policies:

```typescript
const compute = createCluster({
  name: "compute",
  transport: { type: "socket", listen: { port: 4700 } },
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

- `maxEntries` caps stored values per node; the oldest entry is evicted when full.
- `ttlMs` sets the default lifetime; `put` can override it per value.
- `maxBytes` limits the serialized size of one value.

## Error categories

| Category | Meaning |
|---|---|
| `DATA_NOT_FOUND` | The key is missing or expired |
| `CLUSTER_MISMATCH` | The reference belongs to another cluster, or the supervisor has no cluster |
| `TRANSPORT_FAILED` | The fetch could not reach the owning node |
| `DELIVERY_FAILED` | The value is not valid JSON or exceeds `maxBytes` |

## Constraints

- Data references require a cluster bound to the supervisor.
- Values are JSON; shared memory handles stay local to one runtime.
- Any actor holding a reference in the same cluster can read the value until it expires or is deleted.

## See Also

- [Clusters and Transport](./transport.md)
- [Messaging](./messaging.md)
- [Shared Memory](./shared-memory.md)
