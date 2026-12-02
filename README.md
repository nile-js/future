# Future

High-performance actor and task primitives for Typescript, inspired by Erlang

## Why Future?

Imagine you have a function that processes a file. It works. Then one day it hangs, not crashes, not throws, just sits there consuming memory and holding connections. The event loop is frozen. Your server stops responding. And `AbortController` will not save you; it just stops you from waiting while the code keeps running in the background, you basically just ignore to wait for the results, the execution continues.

In a standard JavaScript runtime, you have no way to stop it. No way to reclaim the memory. No way to know what went wrong. You restart the process and hope it does not happen again.

Future changes this. Every actor runs in its own worker thread with its own mailbox, heap, and lifecycle. If it hangs, you kill it on demand like a trigger, the thread dies, memory is freed, and the rest of your system keeps running. You can do this from anywhere: a timeout, a user action, a monitoring signal. The actor stops, resources clean up, and nothing else is affected. When work needs an OS process boundary, declare it with `createVm` instead.

Future makes sure the actors are light and pretty optimized so the system doesn't become so memory hungry and we lose the benefits of doing all this to begin with. This is achieved via 2 tier communication mechanisms between actors where 1 is lighter and default and 2 is zero copy shared immuatable memory strategy which maximum optimization and control and predictable scaling.

The core promise is: **future brings battle tested erlang fault tolerence, self healing and concurrency to javascript so you can run anything, kill it anytime, clean up automatically and restart on failure without dealing with underlying complexity**.

## Install

```bash
bun add @nilejs/future
```

For WASM isolates (`createWasm`), also install the optional peer package:

```bash
bun add @wasmer/sdk
```

Requires Bun 1.4.5 or newer. TypeScript 7 is the development toolchain; TypeScript 5.9.3 or newer is supported as a peer.

## Execution model

An actor is a worker thread with its own mailbox, address, state, and lifecycle.
The function you pass to `spawn` is the actor body. The runtime serializes it
into the worker, owns the mailbox, and supervises it.

Actor state moves through messages and `self`/`ctx`. The body cannot capture
outer variables; worker serialization removes them. Keep state in the message or
context.

One supervisor is one cluster node. `maxActors` is its worker budget, one of
`2`, `4`, `8`, `16`, or `32`, defaulting to the machine's usable parallelism
rounded up to that set. Run more clusters by creating more supervisor nodes.

When work needs an OS process boundary, declare it with `createVm`. The isolation
level is fixed at spawn; moving to a stricter level means a new declaration.

## One actor

```typescript
import { createSupervisor, match, println } from "@nilejs/future";

const supervisor = createSupervisor();

const greeter = supervisor.spawn((self, msg) => {
  match(msg as { msg: string; data?: { name: string } }, {
    greet: (m) => self.emit("greeted", { text: `hi ${m.data?.name}` }),
    _: (m) => self.emit("error", { reason: m.msg }),
  });
}, { name: "greeter" });

greeter.subscribe((msg) => {
  match(msg, {
    greeted: (m) => println((m.data as { text: string }).text),
    _: (m) => println("unknown message:", m.msg),
  });
});

greeter.receive({ msg: "greet", data: { name: "Ada" } });
```

Actors run in worker threads. The body receives each message with `self` and
`ctx`. Results leave through `self.emit` or a reply.

## At a glance

| Feature | What it gives you |
|---|---|
| Worker actors | One worker thread per actor. The default |
| WASM isolates | Sandboxed JS, Python, or compiled `.wasm` with deny-by-default permissions |
| OS process VMs | The same body declared in a separate process for code you cannot trust |
| Actor caps | `2`, `4`, `8`, `16`, or `32` workers per supervisor node |
| Clusters | Connect runtimes over Socket.IO or HTTP |
| Tier 1 messages | Small JSON signals and directed messages |
| Tier 2 shared memory | Zero-copy immutable payloads for large data, local to one runtime |
| Requests | One reply with a timeout |
| Fan-out | One request per target, results and reduction at the originator |
| Supervision | Restart strategies, retries, links, monitors |
| Resources | Validated calls to databases, APIs, and filesystems |
| Capabilities | Narrow resource authority, share, transfer, extend |
| Tasks | Named computations inside an actor, settle as messages |
| Scheduling | Interval, one-time, and cron work |
| Persistence | Durable actor state across restarts |

## Isolation levels

| Level | Runs in | State boundary | Stop behavior |
|---|---|---|---|
| Worker | Its own thread | Serialized body or `{ file }`; no outer variables | The thread stops, memory is reclaimed |
| WASM | Sandboxed WebAssembly isolate | JS, Python, or `.wasm` binary; deny-by-default FS/net/env | Closing the isolate kills the guest and frees its sandbox |
| VM | Its own OS process | Serialized body or `{ file }`; no outer variables | Closing the VM reclaims the process |

Every supervisor actor is a worker. Use `createWasm` for sandboxed JS, Python, or
compiled WASI/WASIX code, and `createVm` when code needs an OS process boundary.
All three accept `{ file: "./handler.ts" }` as an alternative to inline callbacks
or strings.

```typescript
import { createVm, createWasm } from "@nilejs/future";

const vm = createVm(async (self, msg) => {
  self.emit("result", { value: String(msg) });
});

const py = createWasm({ file: "./workers/stats.py" }); // infers runtime: "python"

vm.send("work");
py.send({ msg: "stats", data: { values: [10, 20, 30] } });
await vm.close();
await py.close();
```

## Messaging

Future has two message paths. Use Tier 1 for control and Tier 2 for large data.

### Tier 1: signals and directed messages

```typescript
// Broadcast to subscribers
self.emit("progress", { percent: 0.5 });

// Deliver to one actor
const sent = await ctx.send(other, "ping", { n: 1 });
```

Tier 1 messages are JSON, small, and work across a cluster. `self.emit` reaches
subscribers. `ctx.send` delivers to one actor body.

### Tier 2: shared memory

```typescript
// Write once
const written = await ctx.write({
  msg: "report",
  type: "json",
  data: ctx.fmt.encode({ rows: 10_000 }),
});
if (written.isOk) self.emit("ready", { handle: written.value });

// Read in a receiving actor or on the main thread
if (msg.handle) {
  const report = ctx.read(msg)?.json();
  ctx.release(msg.handle);
}
```

Tier 2 payloads live in shared memory, are immutable after commit, and are free
to read. They stay inside one runtime. Use them for buffers, documents, and
model output read by actors on the same node.

## Remote actors

Remote messaging is declared once with a cluster. After binding, `send` and
`request` take the same actor handles on any node.

```typescript
import { createClusterGroup, createSupervisor } from "@nilejs/future";

const compute = createClusterGroup({
  name: "compute",
  transport: {
    type: "socket.io",
    listen: { port: 4700 },
    peers: { "node-b": "ws://10.0.0.2:4701" },
  },
  auth: { secret: clusterSecret },
});

const supervisor = createSupervisor({ node: "node-a", cluster: compute });
const echo = supervisor.spawn(handler, { name: "echo" });

await supervisor.send(echo, "ping", { n: 1 });
const reply = await supervisor.request(echo, "work", { n: 2 }, { timeoutMs: 2000 });
```

You address actors already running in the other runtime. The same `send`,
`request`, and `reply` calls work from the main thread or inside another actor.
Use a secret of at least 16 bytes and terminate TLS in front of the transport.
Tier 2 shared memory stays local. Remote payloads are JSON.

## Supervision

```typescript
const group = supervisor.createGroup({
  strategy: "one-for-one",
  retry: { max: 5, backoff: "exponential" },
});

const worker = group.spawn(handler, { name: "worker" });
worker.link(dependency);
watcher.monitor(worker);
```

- `one-for-one` restarts the actor which failed.
- `one-for-all` restarts every actor in the group.
- `rest-for-one` restarts the failed actor and the actors spawned after it.
- A link ties two actors together. If either stops, the other stops.
- A monitor receives a `DOWN` message when the watched actor stops.

A named actor keeps its address across a supervised restart.

## Resources and capabilities

Resources let actors call services through a validated boundary. Capabilities
limit which resource methods an actor may use.

```typescript
import { createCapability, createSupervisor } from "@nilejs/future";
import { z } from "zod";

const supervisor = createSupervisor({
  resources: {
    db: {
      query: {
        input: z.object({ sql: z.string() }),
        output: z.any(),
        handler: async ({ sql }) => runQuery(sql),
      },
    },
  },
  capabilities: { enforce: true },
});

const readDb = createCapability({ resource: "db", methods: ["query"], maxUses: 100 });

const reader = supervisor.spawn(async (self, msg, ctx) => {
  const rows = await ctx.resources.db.query({ sql: "select 1" });
  self.emit("rows", { rows });
}, { name: "reader", capabilities: [readDb] });
```

Enforcement is opt-in. Inside an actor you can pass authority on:

```typescript
await ctx.capabilities.share(readDb.id, other);     // both keep it
await ctx.capabilities.transfer(readDb.id, other);  // sender loses it
const narrower = await ctx.capabilities.extend(readDb.id, { maxUses: 10 });
```

Extension only narrows resource, methods, expiry, and uses. Capabilities apply to
resources on one supervisor.

## More building blocks

- Requests: `supervisor.request(actor, "work", data, { timeoutMs })`, reply with `ctx.reply(m, data)`. See [Request and Response](https://github.com/nile-js/future/blob/main/docs/request-response.md).
- Fan-out: `supervisor.fanOut(targets, "work", { dataFor, concurrency, reduce })`. See [Fan-out and Reduction](https://github.com/nile-js/future/blob/main/docs/fan-out.md).
- Tasks: `ctx.task("name", executor)` starts a named computation and sends `task-settled` when it finishes. See [Tasks](https://github.com/nile-js/future/blob/main/docs/tasks.md).
- Scheduling: `createScheduler().every(...)`, `at(...)`, and `cron(...)`. See [Scheduling](https://github.com/nile-js/future/blob/main/docs/scheduling.md).
- Persistence: `createStore({ path })` enables `ctx.state`. See [Persistence](https://github.com/nile-js/future/blob/main/docs/persistence.md).
- Data references: `supervisor.data.put(value)` returns a serializable `ref` for `ctx.data.get`. See [Data References](https://github.com/nile-js/future/blob/main/docs/data.md).

## API at a glance

```typescript
// Supervisor
const actor = supervisor.spawn(callbackOrFile, { name, cluster, capabilities });
await supervisor.send(actor, "msg", data);
await supervisor.request(actor, "msg", data, { timeoutMs });
await supervisor.fanOut(actors, "msg", options);
await supervisor.data.put(value);
supervisor.terminateActor(actor);
await supervisor.shutdown();

// Isolates (VM & WASM)
const vm = createVm(callbackOrFile);
const wasm = createWasm(source, { runtime, permissions, files, timeoutMs });
wasm.receive(fn);
wasm.send(message);
await wasm.close();

// ActorRef
actor.address;
actor.receive(message);
actor.subscribe(fn);
actor.terminate();
actor.link(other);
actor.monitor(other);
actor.read(message);
actor.release(handle);

// Context
self.emit(msg, data);
await ctx.send(actor, msg, data);
await ctx.request(actor, msg, data, options);
ctx.reply(message, data);
await ctx.write({ msg, type, data, share });
ctx.read(message);
ctx.release(handle);
ctx.resources.db.query(args);
ctx.capabilities.share(capability, actor);
ctx.task(name, executor, options);
ctx.abortTask(name);
ctx.spawn(callback);
ctx.terminate();
```

## Message shape

```typescript
type Lock = { readonly boxIndex: number; readonly epoch: number };
type ActorAddress = { readonly cluster?: string; readonly node: string; readonly actor: string };

type Message = {
  readonly msg: string;
  readonly type?: "json" | "string" | "binary" | "cbor";
  readonly data?: unknown;
  readonly handle?: Lock;
  readonly from: ActorAddress;
  readonly id?: string;
};
```

`from` is filled in by the runtime. `handle` is present for Tier 2 payloads.
`id` is present for request messages.

## Good fit

- Agents and tool loops which may hang, with a stop action for any actor
- Data pipelines where one stage must not block or break the others
- Background work with retries, timeouts, and cleanup
- Plugin or multi-tenant code which needs a separate process

## Benchmarks

```bash
bun run bench
```

The suite covers one message round trip, Tier 1 signal throughput, Tier 2
write and read at several sizes, actor start time, and pool concurrency.
Results depend on the machine. Close other heavy programs before running.

## Constraints

- Actor bodies cannot capture outer variables. State arrives through messages,
  `self`, or `ctx`.
- Tier 2 shared memory stays inside one runtime. Remote payloads are JSON.
- Message data must be cloneable.
- Resource methods declare input and output validation.
- Requests are at most once. There are no automatic retries or offline queues.
- Bun 1.4 does not enforce a worker heap limit. Use `createWasm` for sandboxed isolation or `createVm` for a hard OS memory boundary.
- WASM isolates relay messages as JSON and anchor sandbox files inside `/workspace`.
- Supervision events stay inside one supervisor.

## Deep Dives

- [Architecture](https://github.com/nile-js/future/blob/main/docs/architecture.md): Execution model, memory pool, state machine, performance
- [Shared Memory](https://github.com/nile-js/future/blob/main/docs/shared-memory.md): Tier 2, write, read, release, leases
- [Supervision](https://github.com/nile-js/future/blob/main/docs/supervision.md): Strategies, groups, linking, monitoring, termination
- [Diagnostics](https://github.com/nile-js/future/blob/main/docs/diagnostics.md): Configuration, sampling, metrics
- [Resources](https://github.com/nile-js/future/blob/main/docs/resources.md): Validated service calls and cleanup hooks
- [Addressing](https://github.com/nile-js/future/blob/main/docs/addressing.md): Addresses, directed sends, supervision by address
- [Request and Response](https://github.com/nile-js/future/blob/main/docs/request-response.md): Ask one actor for a result with a timeout
- [Fan-out and Reduction](https://github.com/nile-js/future/blob/main/docs/fan-out.md): One request across many actors, reduce at the originator
- [Tasks](https://github.com/nile-js/future/blob/main/docs/tasks.md): Named computations inside an actor
- [Clusters and Transport](https://github.com/nile-js/future/blob/main/docs/transport.md): Connect runtimes over Socket.IO or HTTP
- [Capabilities](https://github.com/nile-js/future/blob/main/docs/capabilities.md): Narrow resource authority, share, transfer, extend
- [Data References](https://github.com/nile-js/future/blob/main/docs/data.md): Pass references to cached JSON values
- [Scheduling](https://github.com/nile-js/future/blob/main/docs/scheduling.md): Timers and cron expressions
- [Persistence](https://github.com/nile-js/future/blob/main/docs/persistence.md): Durable actor state across restarts
- [WASM Isolates](https://github.com/nile-js/future/blob/main/docs/wasm.md): Sandboxed JS, Python, and `.wasm` binaries with opt-in permissions

## Status

Future is under active development. APIs may change as the library evolves.

## Contributing

Contributions are welcome. This is an open source project.

## License

MIT License.
