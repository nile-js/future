# Intent: Phase 3 — actor addressing

## Approved shape (user-approved)
- `ActorAddress = { node: string; actor: string }` — serializable data, transport-agnostic.
- `node` = runtime identity (opaque; transport resolved separately in Phase 4).
- `actor` = stable routable name (`ActorConfig.name`), unique per supervisor.
- `ActorId` stays the internal instance identity (diagnostics, maps, sets).
- `Message.from` becomes an `ActorAddress`; directed actor→actor Tier 1 send.
- Local routing only in this phase. Foreign `node` throws "remote transport not implemented (Phase 4)".

## Types (`src/future/types.ts`)
```ts
export type ActorAddress = { readonly node: string; readonly actor: string };

// ActorConfig: name is now the routable identity (required-unique when set).
// SupervisorConfig: node?: string (default generateId("node")); Supervisor.node: string.
// ActorSelf: + address: ActorAddress (id remains the instance id).
// ActorContext: + send(to: ActorAddress, msg: string, data?: unknown): Promise<Result<void, string>>.
// Supervisor: + node: string; + send(...): Promise<Result<void, string>>.
// ActorRef: + address: ActorAddress.
// Message: from: ActorAddress.
// InboxEntry.from / WorkerInboxMessage.from: ActorAddress.
// WorkerInitPayload: + address: ActorAddress.
// WorkerToMainMessage: + SendToMessage { type: "SEND_TO"; requestId; to; msg; data? }.
// MainToWorkerMessage: + SendResultMessage { type: "SEND_RESULT"; requestId; error? }.
```
`BoxEntry.from`, `linkedActors`, `monitoredActors`, `ShareConfig` arrays and diagnostics keep
`ActorId` — they are process-local bookkeeping, not addresses.

## Semantics
- **Identity**: on spawn, `address = { node: supervisor.node, actor: options.name ?? actorId }`.
  Duplicate live name in the same supervisor throws (name doubles as the existing
  timeout-override key, so uniqueness is now enforced).
- **Stability**: group restart re-spawns with the stored config; a named actor keeps its
  address and the address→state route follows the new instance. Unnamed actors get the
  generated instance id as `actor` and are not stable across restart.
- **`send` returns `Promise<Result<void, string>>`** everywhere (`supervisor.send`,
  `ctx.send`), the same awaitable shape as `ctx.write` — so local, worker and Phase 4
  remote callers share one API and the transport can slot in unchanged. Never throws.
  - `Ok(undefined)` = message was routed into a live actor's delivery queue (not proof of
    handling; processing failures still surface via the actor's error path).
  - `Err` = unknown address, terminated target, foreign `node` ("remote transport not
    implemented (Phase 4)"), or worker request timeout.
- **Delivery**: local target → one Tier 1 `Message { msg, data, from }` through the existing
  path (local pump queue / worker `MSG`). Worker sender → `SEND_TO { requestId, to, msg,
  data }`; supervisor routes and replies `SEND_RESULT { requestId, error? }` (Result is not
  auto-cloneable across the worker boundary). Supervisor injects `from` from sender state.
  No new queue semantics.
- **Sender identity**: main-thread `supervisor.send` uses
  `{ node, actor: "__main_thread__" }` (the existing authorization sentinel).
- **`self.send` is unchanged**: it publishes to subscribers/pubSub. `ctx.send` is the
  directed path to another actor's callback. Different intents, both retained.
- **DOWN** payload becomes `{ address, reason }` (was `{ id, reason }`).

## Implementation
1. `types.ts` — add types above; update `Message`/`InboxEntry`/worker protocol unions/JSDoc.
2. `supervisor.ts`:
   - `SupervisorConfig.node` resolution; expose `supervisor.node`.
   - Address creation in `spawnLocalActor` and `spawnActor` (worker); store on
     `InternalActorState.address`; `addressToId` index keyed `${node}\u0000${actor}`.
   - Duplicate-name guard; clean the index in `terminateActor`.
   - `deliverToActor(targetId, message)` helper: local → `state.local.enqueue`, worker →
     `channel.send({ type: "MSG", data: message })`.
   - `supervisor.send`, local `ctx.send`; `SEND_TO` handler for workers (resolve the
     request with `SEND_RESULT`).
   - `handleSend`/`handleCommit`/DOWN construct `from` from `state.address`.
   - `createActorRef` receives `address`.
3. `worker-bootstrap.ts` — `self.address` from INIT; `ctx.send` posts `SEND_TO` with a
   `pendingSends` correlation map (same timeout pattern as resource calls) and resolves
   `Result` from `SEND_RESULT`.
4. `actor.ts` — `ActorRef.address`.
5. Tests — new `tests/future/addressing.spec.ts`; update `from` assertions in
   `supervisor.spec.ts`; docs-verify coverage for the README snippet.
6. Docs — README "Addressing" section, `spec.md` identity/address section, `context.md`.

## Test plan (`tests/future/addressing.spec.ts`, ~11)
1. `ref.address` = `{ node: sup.node, actor: "name" }`; default node differs per supervisor.
2. Unnamed actor address uses the instance id.
3. Duplicate name throws.
4. local→local `ctx.send` delivers with `from` = sender address.
5. `supervisor.send` delivers with `from` = main-thread address.
6. worker→local and local→worker `ctx.send`.
7. Unknown / terminated address → `Err`; `send` never throws.
8. Foreign node → `Err("remote transport not implemented (Phase 4)")`.
9. Named actor keeps its address across group restart; address reaches the new instance.
10. `self.send` and Tier 2 `INBOX` carry address `from`.
11. DOWN payload carries address.

## Non-goals
- `link`/`monitor` by address (Phase 4, with cross-node failure semantics).
- Directed Tier 2 (sending a box handle to one actor) — Phase 8 distributed data.
- Transport, node discovery, remote routing, request/response (Phases 4–5).
- Capabilities/authority (Phase 7); knowing an address grants local routing only.
- Cross-supervisor registry — an address is resolvable by the supervisor that owns it.

## Blast radius
- `Message.from` type change touches `handleSend`, `handleCommit`, DOWN, both ctx builders;
  3 existing test assertions assume a string `from` and must change; docs mention it.
- `ActorConfig.name` becomes unique — no current suite spawns duplicate names (checked).
- All other changes are additive to public types (`node`, `address`, `send`).
- No worker protocol removals; two union variants added (`SEND_TO`, `SEND_RESULT`).

## DX follow-ups (approved after review)
- `self.send` → `self.emit` (broadcast); `ctx.send`/`supervisor.send` stay directed.
  `VmSelf` renamed too for consistency.
- `ActorSendResult = Result<void, ActorErrorCode> & { raw?: ActorError }` — slang
  `Err` carries a string, so the code is `error` and the message rides `raw`.
- `link`, `monitor`, `terminateActor` accept an `ActorRef`/`ActorId` or an
  `ActorAddress`; worker LINK/MONITOR protocol carries `{ address, fromId? }`.
- `createSupervisor()` works with no config (defaults `maxActors: 100`,
  `memory: { poolSize: 8, boxSize: "1mb" }`).
- Test runner unified on `bun:test` (diagnostics spec no longer imports vitest).

## Known limitation to document
- `Ok` means "routed to a live actor's queue", not "handled". Any stronger delivery
  reporting belongs to a future `request()`/capability layer, not `send`.
- `self.emit` stays `void` (broadcast to subscribers) — it is not directed delivery.
