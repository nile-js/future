# Task: Phase 3 — actor addressing

- [x] `ActorAddress { node, actor }` type + `SupervisorConfig.node` / `supervisor.node`
- [x] Stable named identity (`config.name`, unique per supervisor, survives restart)
- [x] `Message.from` / `InboxEntry.from` / DOWN payload → addresses
- [x] `supervisor.send` + `ctx.send` → `Promise<ActorSendResult>`
- [x] Worker `SEND_TO` / `SEND_RESULT` protocol with timeout + pending map
- [x] `ActorRef.address`, `self.address`, child refs carry addresses
- [x] Docs: README Addressing section, spec §5 addressing, supervision DOWN, context.md
- [x] DX fold-in: `self.emit` (was `self.send`), typed `ActorSendResult` codes, address-accepting `link`/`monitor`/`terminateActor`, zero-config `createSupervisor()`, bun:test everywhere
- [x] typecheck + 454/454 tests green, build clean

## Design (approved — see intent.md)
- `ActorAddress = { node, actor }`, serializable; `ActorId` stays the internal instance id.
- `actor` = `config.name` (unique, stable across supervised restart) else instance id.
- `node` = supervisor node (config or generated); transport resolved in Phase 4.
- `send` returns `Result`: err on unknown/terminated address, worker timeout, foreign node.
- Local routing only; foreign node → `Err("remote transport not implemented (Phase 4)")`.

## Follow-up (deferred DX)
- Surface APIs should take the actor object (ActorRef) and extract `.address` internally —
  `supervisor.send(greeter, ...)` / `ctx.send(greeter, ...)`. Addresses are internal business;
  users should not have to build or pass `{ node, actor }` directly.

## Learnings
- `_noNestedResult` guards in 0.2.3 `safeTry` are fine for concrete return types; avoid
  reusing the type parameter across the callback result.
- Fire-and-forget can stay `Result` because worker sends are correlated (`SEND_TO`/
  `SEND_RESULT`) — a request id + timeout is the same pattern as resource calls.
- Group restart terminates before respawn, so address-index cleanup + re-registration
  preserves named addresses without special-casing the group manager.
- `self.send` is a broadcast; directed delivery must go through `deliverToActor`, which
  reuses the local pump queue and worker `MSG` path.
