# Documentation

Everything you can do with `@nilejs/future`. Each topic links to its full guide or reference.

## Concepts

- [Architecture](./architecture.md): Worker threads, WASM isolates, VM processes, actor caps, and the shared memory pool
- [Addressing](./addressing.md): Stable actor addresses, directed sends, and supervision by address
- [Messaging](./messaging.md): `send` and `receive` calls, immediate results, reactive replies, `@nilejs/future/fp`, and error categories

## Guides

- [Shared Memory](./shared-memory.md): Write large payloads once and read safely with `use()`
- [Supervision](./supervision.md): Restart strategies, groups, links, monitors, and child actors
- [WASM Isolates](./wasm.md): Run sandboxed JavaScript, Python, or `.wasm` binaries with opt-in permissions
- [Fan-out](./fan-out.md): Dispatch one message across many actors with bounded concurrency
- [Clusters and Transport](./transport.md): Connect runtimes over socket or HTTP transport
- [Resources](./resources.md): Expose validated main-thread services and cleanup hooks
- [Capabilities](./capabilities.md): Grant, share, transfer, and narrow resource authority
- [Tasks](./tasks.md): Run named async computations inside an actor
- [Data References](./data.md): Pass cached JSON values across a cluster by reference
- [Scheduling](./scheduling.md): Run work on intervals, at specific times, or on cron expressions
- [Persistence](./persistence.md): Keep durable actor state across restarts

## Reference

- [Diagnostics](./diagnostics.md): Configuration options, sampling, and metric shapes
- [ADR-006: Bun-Only Runtime](./ADR-006-bun-only-runtime.md): Why Future targets Bun

## Agent skill

- [skill/SKILL.md](../skill/SKILL.md): Concise reference and conventions for AI coding agents
