# Diagnostics

Configure runtime metric collection, sampling, and inspect supervisor or per-actor diagnostics

## Configuration

Enable diagnostics when creating a supervisor:

```typescript
const supervisor = createSupervisor({
  diagnostics: {
    enabled: true,
    sampleRate: 1.0,
    track: {
      actorLifetimes: true,
      writeQueueDepth: true,
      bufferUtilization: true,
      authorizationEvents: true,
      inboxDepth: true,
      resourceCallLatency: true,
    },
  },
});
```

### Configuration fields

| Field | Type | Default | Description |
|---|---|---|---|
| `enabled` | `boolean` | `false` | Master switch; disabled mode incurs zero collection overhead |
| `sampleRate` | `number` | `1.0` | Fraction of events sampled, from `0.0` to `1.0` |
| `track` | `object` | `{}` | Per-metric toggles; omitted metrics are not collected |

### Track options

| Option | Type | Description |
|---|---|---|
| `actorLifetimes` | `boolean` | Actor start and stop durations |
| `startTimes` | `boolean` | Actor creation time |
| `processLifetimes` | `boolean` | Worker thread uptime |
| `writeQueueWait` | `boolean` | Shared memory box allocation wait time |
| `writeQueueDepth` | `boolean` | Pending write queue length |
| `messageLatency` | `boolean` | Send-to-receive latency |
| `bufferUtilization` | `boolean` | Shared memory pool usage |
| `heartbeatIntervals` | `boolean` | Time between actor heartbeats |
| `resourceCallLatency` | `boolean` | Resource handler execution time |
| `authorizationEvents` | `boolean` | Granted versus denied shared memory reads |
| `inboxDepth` | `boolean` | Per-actor inbox queue size |
| `refCountHistory` | `boolean` | Shared memory box reference count history |

## Per-actor diagnostics

Call `actor.getDiagnostics()` to read live metrics for one actor. Returns `FutureResult<ActorDiagnostics>`:

```typescript
const diag = actor.getDiagnostics();
if (diag.isOk) {
  println("Lifetime ms:", diag.value.lifetimeMs);
  println("Heartbeats:", diag.value.heartbeatCount);
}
```

```typescript
type ActorDiagnostics = {
  readonly id: ActorId;
  readonly lifetimeMs: number;
  readonly heartbeatCount: number;
  readonly lastHeartbeatAt: number;
  readonly messageCount: number;
  readonly terminationReason?: string;
};
```

Calling `getDiagnostics()` on a stopped actor returns an `Err` with category `ACTOR_STOPPED`.

## Supervisor diagnostics

Call `supervisor.getDiagnostics()` for aggregate metrics across all actors and the shared memory pool:

```typescript
const diag = supervisor.getDiagnostics();
if (diag.isOk) {
  println("Active actors:", diag.value.activeActors);
  println("Pool utilization:", diag.value.memoryPool.utilization);
}
```

```typescript
type SupervisorDiagnostics = {
  readonly activeActors: number;
  readonly totalActorsSpawned: number;
  readonly totalActorsTerminated: number;
  readonly memoryPool: {
    readonly poolSize: number;
    readonly boxesInUse: number;
    readonly utilization: number;
  };
  readonly actors: readonly ActorDiagnostics[];
  readonly writeQueueWait?: { readonly avgMs: number; readonly maxMs: number; readonly totalWaits: number };
  readonly writeQueueDepth?: { readonly avgDepth: number; readonly maxDepth: number; readonly totalSamples: number };
  readonly authorization?: { readonly granted: number; readonly denied: number };
  readonly inboxDepth?: { readonly maxDepth: number; readonly avgDepth: number; readonly perActor: ReadonlyArray<[ActorId, number]> };
  readonly refCounts?: { readonly avgRefCount: number; readonly maxRefCount: number; readonly samples: ReadonlyArray<{ readonly boxIndex: number; readonly refCount: number }> };
  readonly processLifetimes?: { readonly avgMs: number; readonly maxMs: number; readonly perActor: ReadonlyArray<[ActorId, number]> };
};
```

Optional metric fields appear only when enabled under `track`.

## See Also

- [Architecture](./architecture.md)
- [Supervision](./supervision.md)
- [Shared Memory](./shared-memory.md)
