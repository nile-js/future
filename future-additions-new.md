# Future Distributed Actor Additions

**Status:** Implemented (phases 1-10; see task.md/context.md)
**Scope:** Distributed actors, actor-owned computations, capabilities, distributed execution, scheduling, and optional persistence.

---

## 0. Implementation Principle

> **Extend Future; do not rebuild Future around these additions.**

These specifications describe **new capabilities and changes to Future**, not a replacement architecture.

Before implementing any addition:

1. Inspect the current Future implementation.
2. Identify the existing subsystem responsible for the closest behavior.
3. Understand its actual runtime path, types, lifecycle, state, cleanup, and error handling.
4. Extend that implementation where practical.
5. Introduce a new abstraction only when the existing architecture genuinely cannot support the required behavior.
6. Keep changes incremental and independently testable.

### Hard rule

**Do not invent APIs, files, managers, registries, protocols, or abstractions before inspecting the existing implementation and establishing that they are needed.**

---

# 1. Actor Placement

## Decision

`spawn()` supports three actor placements:

```text
local
worker
remote
```

All three use the same actor/message semantics.

## Why

Applications should be able to move computation between:

* same-process execution
* isolated worker execution
* another Future runtime

without changing the fundamental actor programming model.

Placement determines **where execution happens**, not what an actor is.

## Local Actor

A local actor is a normal function with actor semantics.

It:

* runs in the local runtime
* retains normal lexical/closure access
* has actor identity
* participates in message handling
* participates in lifecycle and supervision
* can communicate with worker and remote actors

Local actors exist primarily to provide lightweight actor semantics for ordinary application logic.

## Worker Actor

Worker actors retain the existing isolated worker execution model.

They:

* execute behind a worker boundary
* do not access the parent's lexical scope
* can be independently terminated
* provide the hard execution/fault boundary

Worker isolation must not be weakened merely to make the actor API uniform.

## Remote Actor

A remote actor represents an actor hosted by another Future runtime.

The caller does not need to know whether the remote actor is implemented as a local or worker actor on its host.

## Where

Extend the existing actor creation/spawn path and follow the existing lifecycle:

```text
spawn
  ↓
actor identity
  ↓
actor reference
  ↓
message dispatch
  ↓
lifecycle
  ↓
supervision
```

The exact implementation seam must be established by inspecting the current source.

## Do Not

* Create separate fundamental actor abstractions for local/worker/remote.
* Make local actors secretly create workers.
* Give worker actors parent lexical scope.
* Make remote actors remote JavaScript objects.
* Leak placement-specific semantics into application messages.
* Create `spawnLocal`, `spawnWorker`, and `spawnRemote` unless repository inspection proves the existing API cannot express placement cleanly.

---

# 2. Actors Coordinate SuperPromises

## Decision

Any actor may create and manage multiple `SuperPromise` computations.

```text
Actor
 ├── SuperPromise A
 ├── SuperPromise B
 ├── SuperPromise C
 └── ...
```

Actor messages can control those computations.

## Why

A `SuperPromise` represents a computation.

An actor represents a persistent, addressable entity that can coordinate multiple computations over time.

This is especially important for agent workloads where an actor may simultaneously manage:

* model calls
* tool calls
* research
* timers
* background computation
* retries
* cancellation

## Conceptual Flow

```text
message
   ↓
actor message matching
   ↓
identify computation
   ↓
control SuperPromise / Signal
   ↓
result/event
```

## Where

Integrate with the existing:

* actor execution
* actor context
* message handling
* slang-ts `SuperPromise` / `Signal`

Do not create another promise/task abstraction inside Future.

## Do Not

* Make every `SuperPromise` an actor.
* Replace `SuperPromise` with actors.
* Require every actor to own a `SuperPromise`.
* Duplicate `SuperPromise` cancellation or signaling semantics.
* Expose unnecessary SuperPromise implementation details as the actor protocol.

---

# 3. Promise Failure Is Not Execution Termination

## Decision

Future explicitly distinguishes computation outcome from execution lifecycle.

```text
SuperPromise failure
        ≠
execution termination
```

A rejected or `Err` SuperPromise does not inherently terminate the execution performing the work.

## Why

Promises represent computation outcomes and control.

Worker termination represents destruction of the execution boundary.

These are different safety mechanisms.

## Model

```text
SuperPromise
  ├── result
  ├── completion
  └── abort/control

Worker Actor
  └── execution boundary termination
```

## Where

Apply this distinction consistently across:

* actor lifecycle
* SuperPromise integration
* cancellation
* worker termination
* supervision

## Do Not

* Treat promise rejection as process termination.
* Automatically kill an actor because one SuperPromise failed.
* Claim promise cancellation provides worker-level fault isolation.
* Create ambiguous cancellation semantics that hide the distinction.

---

# 4. Remote Actors Use Message Passing

## Decision

Remote actor communication remains fundamentally message-based.

```text
send(message, actorAddress)
```

is the semantic model.

Not:

```text
remoteObject.someMethod(...)
```

## Why

Future retains Erlang-style actor semantics across process and network boundaries.

The network must not introduce a second programming model.

## Conceptual Flow

```text
Future message
      ↓
remote transport
      ↓
Future runtime
      ↓
remote actor
```

## Where

Extend the existing:

* actor identity
* actor references
* message envelopes
* message routing
* request/response
* lifecycle

## Transport

Initial transports may include:

* WebSocket
* HTTPS POST

Transport is an implementation detail.

## Do Not

* Serialize arbitrary closures for remote execution.
* Turn actors into remote objects.
* Make a central coordinator mandatory.
* Expose WebSocket/HTTP details to application actors.
* Make transport semantics part of the actor programming model.

---

# 5. Direct Actor-to-Actor Remote Communication

## Decision

An actor may communicate directly with another actor when it has the required address and authority.

```text
Actor A ─────────────→ Actor C
```

Communication does not need to pass through the actor that created either actor.

## Why

This supports decentralized actor networks and agent swarms.

It allows:

* worker-to-worker communication
* dynamic workflows
* distributed agents
* decentralized coordination

## Where

Extend actor addressing and remote message routing.

## Do Not

* Require all messages to pass through a global coordinator.
* Make the supervisor a universal message router.
* Confuse actor creation/ownership with communication authority.

---

# 6. `request()` Remains Request/Response Over Messaging

## Decision

Future's request/response API remains an ergonomic convenience over actor messaging.

Conceptually:

```text
request
  ↓
request message
  ↓
actor
  ↓
response message
  ↓
request result
```

## Why

Request/response is useful while preserving the underlying message-oriented actor model.

## Where

Extend the existing request implementation.

Do not create a separate remote RPC subsystem.

## Do Not

* Make request/response the only actor communication mode.
* Turn `request()` into remote object invocation.
* Make fire-and-forget messaging secondary.
* Introduce a second RPC architecture.

---

# 7. Distributed Fan-Out

## Decision

Future supports distributing tasks across compatible actor instances.

Example:

```text
                 ┌── Actor A
                 │
Originator ──────┼── Actor B
                 │
                 └── Actor C
```

A workload may therefore execute:

```text
100 tasks
   ↓
10 actor instances
   ↓
parallel execution
```

## Why

This directly supports:

* agent swarms
* concurrent workflows
* parallel research
* batch processing
* distributed computation

## Where

Implement as a higher-level facility above the core actor primitive.

## How

The distributed execution layer should:

1. Identify eligible actor instances.
2. Dispatch tasks through normal actor messages.
3. Associate each task with its originator.
4. Receive task results.
5. Perform reduction at the originator.

## Do Not

* Introduce actor cloning.
* Dynamically ship arbitrary closures between nodes.
* Put workload-specific reduction semantics into the actor primitive.
* Build a new scheduler before existing actor addressing/routing requires one.

---

# 8. Originator-Side Reduction

## Decision

Distributed task results semantically return to the **originator of the task**.

```text
              Originator
             /    |    \
            ↓     ↓     ↓
          Actor A Actor B Actor C
            │      │      │
            └──────┴──────┘
                   ↓
              task results
                   ↓
              Originator
                   ↓
                reduce
```

## Why

The originator owns the distributed operation and therefore owns the semantic reduction.

Remote actors execute tasks; they do not need to know the complete workload.

## Where

Distributed task orchestration layer.

## Do Not

* Require remote actors to send results to one another.
* Make distributed reduction trees part of the public semantics.
* Make workers responsible for global workload state.
* Prematurely optimize the topology.

The physical implementation may later optimize result movement as long as observable semantics remain unchanged.

---

# 9. Capabilities

## Decision

Future adds a capability-based authority layer alongside the existing resource system.

Capabilities control what an actor is authorized to access or operate.

## Fundamental Operations

```text
share
transfer
extend
```

## Why

Actor addresses and resource authority are separate concepts.

Knowing where an actor is does not automatically grant unrestricted authority over everything it can access.

## Where

Capabilities sit above/alongside Future's existing resource mechanisms.

```text
Actor
  ↓
Capability
  ↓
Resource / operation
```

The existing resource system remains the underlying resource mechanism.

## Do Not

* Replace the existing resource system with capabilities.
* Create a second resource implementation.
* Treat capabilities as merely permission strings.
* Make capability semantics depend on the network transport.

---

# 10. Capability Operations

## `share`

Another actor receives access to the same capability.

```text
A ──share──→ B

A retains authority
B gains access
```

## `transfer`

Authority moves from one actor to another.

```text
A ──transfer──→ B

A loses authority
B becomes holder
```

## `extend`

A new capability is derived from an existing capability.

```text
Base capability
       ↓
     extend
       ↓
Derived capability
```

`extend` means **derivation/enhancement**, not sharing.

## Do Not

Do not collapse the three operations into a generic `grant`.

In particular:

```text
extend ≠ share
extend ≠ unrestricted escalation
```

---

# 11. Capability Extension Is Monotonic

## Decision

A derived capability cannot exceed the authority constraints of its source.

For example:

```text
leased capability
       ↓
     extend
       ↓
leased-constrained derived capability
```

It cannot become:

```text
leased capability
       ↓
     extend
       ↓
permanent unrestricted capability
```

## Why

Otherwise capability extension becomes an authority-escalation mechanism.

## Where

Capability derivation and validation.

## How

Derived capabilities must preserve relevant constraints from their source.

The exact mechanism must be grounded in Future's existing resource/ownership implementation before being designed.

## Do Not

* Rely on documentation to enforce this.
* Allow callers to strip source constraints.
* Implement unrestricted extension.
* Build a complete ownership/borrow checker before the basic capability model is proven.

---

# 12. Borrowing and Lease Semantics

## Decision

The capability/resource model should leave room for stronger ownership semantics such as:

```text
shared access
exclusive access
temporary lease
```

but the first implementation should remain minimal.

## Why

Distributed actors increase the importance of safe concurrent resource access.

However, over-designing ownership semantics before concrete requirements are known creates unnecessary complexity.

## Where

Capability/resource boundary.

## Implementation Direction

First establish:

* authority identity
* sharing
* transfer
* derivation
* lease constraints

Then introduce richer borrowing semantics based on actual use cases.

## Do Not

* Implement a Rust borrow checker in Future.
* Make every resource exclusive.
* Introduce locks merely because actors are distributed.
* Build complex lifetime machinery prematurely.

---

# 13. Preserve Existing Data-Transfer Mechanisms

## Decision

Distributed actors extend Future's existing distinction between control messages and large/shared data.

```text
control data
    ↓
messages

large/shared data
    ↓
existing context/resource/shared-data mechanisms
```

## Why

Large data should not automatically become actor control messages.

This is particularly important for agent workloads involving:

* documents
* datasets
* model outputs
* embeddings
* tool results

## Where

Extend the existing Future context/resource/shared-data implementation.

## How

For remote actors, the physical implementation may eventually use:

* transfer
* caching
* remote references
* chunking
* streaming

without changing the application-level actor model.

## Do Not

* Serialize every value by default.
* Create an unrelated distributed-memory abstraction.
* Discard existing shared-memory/handle mechanisms.
* Make cached data automatically globally accessible.

---

# 14. Distributed Data Cache / Context

## Decision

Future may extend its existing context/resource model to efficiently share or cache data required by distributed actors.

## Why

Repeatedly transmitting large data is wasteful.

An agent workflow may reuse the same:

```text
document
research result
embedding
model output
tool result
```

across multiple tasks.

## Where

Above existing Future context/resource/data mechanisms.

## How

First inspect the existing handle, lifecycle, ownership, and cleanup implementation.

Then determine whether distributed references can reuse those semantics.

## Do Not

* Build a global cache without a concrete requirement.
* Treat cache presence as authorization.
* Make cached data globally visible.
* Introduce cache semantics into the fundamental actor protocol.

---

# 15. Optional Cron / Scheduling Facility

## Decision

Future gains an optional, timezone-aware scheduling facility.

## Why

Applications and agents need:

* recurring tasks
* delayed execution
* scheduled workflows
* periodic maintenance

Scheduling is useful but is not fundamental to actor semantics.

## Where

A runtime facility above the actor primitive.

```text
Scheduler
    ↓
Future actor/task
```

A node-local cron implementation may provide the scheduling mechanism.

## How

Scheduling should trigger normal Future work rather than introducing a separate execution model.

## Do Not

* Make scheduling mandatory.
* Make cron part of actor identity.
* Couple the actor primitive to a specific cron implementation.
* Require every Future runtime to run a scheduler.

---

# 16. Optional SQLite Persistence

## Decision

Future gains an optional SQLite persistence layer.

## Why

Some applications need durable:

* actor state
* workflow metadata
* scheduled work
* recovery information

Others need none of these.

## Where

Persistence remains separate from core actor execution.

```text
Actor
  ↓
optional persistence
```

## How

First identify existing actor state and lifecycle boundaries.

Persistence should attach to those boundaries rather than replacing the actor state model.

## Do Not

* Make SQLite mandatory.
* Automatically persist every actor.
* Turn actor state into database rows as the primary programming model.
* Introduce persistence before identifying what actually requires durability.

---

# 17. Recoverable Actors / Workflows

## Decision

Optional persistence and scheduling may support actors/workflows that recover after runtime/process interruption.

Durability is opt-in.

## Why

This gives Future long-running workflow capabilities without making every actor a durable workflow.

## Where

Higher-level runtime facility.

## Recovery Contract

Before implementation, explicitly define:

```text
What state is persisted?
When is it persisted?
What happens after restart?
What messages are recovered?
What computations are restarted?
```

These answers must be grounded in the actual Future lifecycle implementation.

## Do Not

* Make all actors implicitly durable.
* Introduce event sourcing everywhere.
* Assume arbitrary in-memory closures can be restored.
* Claim persistence automatically provides Temporal-style deterministic replay.

---

# 18. Distributed Algorithms Remain Above the Core

## Decision

Algorithms such as:

* Raft
* gossip
* distributed locks
* stronger consistency protocols
* replicated state machines

remain higher-level protocols built on Future actors and messages.

## Why

They solve coordination and consistency problems rather than defining the actor primitive.

## Where

Separate libraries/modules above core Future.

```text
Future core
   ↓
actors + messages
   ↓
higher-level protocols
   ├── Raft
   ├── gossip
   └── other coordination
```

## Do Not

* Put Raft into the actor primitive.
* Make every actor participate in consensus.
* Create global consistency by default.
* Make distributed coordination mandatory.

---

# 19. No Cap'n Web Object Model

## Decision

Future may borrow selected implementation ideas from object-capability systems such as Cap'n Web, but Future's semantic model remains actor/message based.

## Why

Object RPC and actor messaging represent different programming models.

Future's model is:

```text
actor
  ↓
message
  ↓
actor
```

not:

```text
object
  ↓
remote method
  ↓
object
```

## Potential Ideas Worth Borrowing

Where useful:

* capability-oriented authority
* efficient remote references
* promise pipelining concepts
* transport optimizations

These must remain implementation techniques.

## Do Not

* Make remote actors behave as ordinary remote objects.
* Introduce arbitrary remote method invocation.
* Replace message semantics with object references.
* Allow transport optimizations to redefine actor semantics.

---

# 20. Supervision Remains the Fault Model

## Decision

Local, worker, and remote actors integrate with Future's existing supervision/lifecycle mechanisms.

## Why

Self-healing is a primary purpose of Future.

Remote failure should become another actor lifecycle/failure condition rather than requiring an entirely separate fault model.

## Where

Extend existing:

* supervisor
* monitor
* link
* restart
* terminate
* lifecycle

mechanisms.

## How

First inspect how these are currently represented and routed.

Then add only the distributed lifecycle information required.

## Do Not

* Create a second supervision architecture.
* Duplicate restart strategies.
* Treat all network failures as equivalent to actor crashes.
* Automatically retry every remote message without defining delivery semantics.

---

# 21. Transport Is Replaceable

## Decision

Remote actor semantics must not depend on a specific network transport.

Initial transports may include:

```text
WebSocket
HTTPS POST
```

## Why

Transport will evolve independently from actor semantics.

Different environments will require different transport characteristics.

## Where

Below the remote message layer.

```text
Actor
  ↓
Future message protocol
  ↓
transport adapter
  ↓
network
```

## How

Define the smallest internal transport contract required for:

* message delivery
* response delivery
* connection state
* transport failure reporting

Exact interfaces must be derived from the existing Future architecture.

## Do Not

* Expose sockets to actors.
* Put WebSocket logic in actor handlers.
* Make HTTP semantics part of actor messages.
* Build a universal networking framework prematurely.

---

# 22. Distributed Execution Does Not Require Code Mobility

## Decision

Future does not need arbitrary actor code/closure migration between runtimes.

Distributed execution operates across compatible actor instances already running on available Future runtimes.

## Why

The target use case is:

```text
100 tasks
   ↓
available actor instances
   ↓
parallel execution
```

not:

```text
serialize closure
   ↓
ship closure
   ↓
reconstruct runtime
   ↓
execute
```

## Where

Distributed task routing/scheduling.

## How

Actors can be configured or advertised as capable of particular work.

The originator dispatches tasks to eligible instances.

## Do Not

* Serialize arbitrary closures.
* Dynamically clone actors across machines.
* Build a distributed JavaScript VM.
* Confuse task distribution with actor migration.

---

# 23. Agent Swarms Are a Composition, Not a New Primitive

## Decision

Agent swarms should emerge from Future's existing/new primitives:

```text
actors
+
messages
+
SuperPromises
+
supervision
+
distributed addressing
```

## Why

This keeps Future general-purpose while making agent workloads a natural use case.

Example:

```text
Supervisor
    │
    ├── Planner
    │
    ├── Researcher × N
    │
    ├── Coder × N
    │
    └── Reviewer × N
```

## Do Not

* Create `AgentActor` as a core Future primitive.
* Put LLM-specific concepts into Future.
* Make Future depend on a specific AI SDK.
* Hard-code swarm topology.

---

# 24. Implementation Order

## Decision

Implement additions incrementally according to dependency and repository seams.

Initial order:

```text
Phase 1
Local actor semantics
        ↓
Phase 2
Actor-owned SuperPromises
        ↓
Phase 3
Actor addressing
        ↓
Phase 4
Remote message transport
        ↓
Phase 5
Remote request/response
        ↓
Phase 6
Distributed fan-out/reduction
        ↓
Phase 7
Capabilities
        ↓
Phase 8
Distributed data/context
        ↓
Phase 9
Cron
        ↓
Phase 10
SQLite persistence/recovery
```

This order is provisional.

If repository inspection reveals a better dependency order, implementation should follow the actual architecture.

## Why

Each layer should establish a working primitive before higher layers depend upon it.

## Do Not

* Implement every feature simultaneously.
* Redesign Future before identifying integration points.
* Create speculative abstractions for later phases.
* Implement persistence before understanding lifecycle boundaries.
* Implement distributed optimizations before distributed semantics work.

---

# 25. Repository Grounding Requirement

## Decision

Whenever the specification does not prescribe the exact implementation location, the implementation agent must inspect the repository first.

The process is:

```text
Decision
   ↓
Existing Future subsystem
   ↓
Relevant source files/types/functions
   ↓
Current runtime path
   ↓
Extension point
   ↓
Minimal change
```

## Example

For remote actors:

```text
Remote actor
    ↓
inspect existing:
    ├── ActorRef
    ├── actor identity
    ├── message envelope
    ├── routing
    ├── receive/request
    ├── lifecycle
    └── supervision
         ↓
identify smallest extension point
         ↓
implement
```

## Do Not

The implementation agent must not invent components such as:

```text
RemoteActorManager
DistributedActorRegistry
GlobalMessageBroker
CapabilityManager
DistributedScheduler
```

unless repository inspection demonstrates that such a component is actually necessary.

The name itself is not a design requirement.

---

# 26. Future Semantic Center

The resulting architecture should preserve this hierarchy:

```text
                         Future
                           │
                         Actor
                           │
              ┌────────────┼────────────┐
              │            │            │
            Local        Worker       Remote
              │            │            │
              └────────────┼────────────┘
                           │
                     Message Model
                           │
                  ┌────────┴────────┐
                  │                 │
             SuperPromise       Supervision
                  │                 │
             computation        lifecycle
                  │
            ┌─────┴─────┐
            │           │
       capabilities   context/data
            │           │
            └─────┬─────┘
                  │
            Higher-level
              facilities
                  │
       ┌──────────┼───────────┐
       │          │           │
    fan-out      cron      persistence
       │
    workflows
       │
   agent swarms
```

---

# 27. Non-Negotiable Invariants

The following are architectural invariants.

1. **One actor model across local, worker, and remote placement.**
2. **Local actors retain lexical scope.**
3. **Worker actors retain the hard execution/fault boundary.**
4. **SuperPromise is computation, not an actor replacement.**
5. **Promise failure does not inherently terminate execution.**
6. **Remote actors communicate through messages.**
7. **Remote actors may directly address other actors they have authority to reach.**
8. **`request()` is convenience over message exchange, not object RPC.**
9. **Distributed task results semantically return to their originator.**
10. **The originator owns distributed reduction.**
11. **Capabilities govern authority without replacing the resource system.**
12. **`share`, `transfer`, and `extend` are distinct operations.**
13. **Capability extension cannot increase authority beyond source constraints.**
14. **Large/shared data should build upon existing Future data mechanisms.**
15. **Cron is optional.**
16. **Persistence is optional.**
17. **Durability is opt-in.**
18. **Distributed algorithms remain higher-level protocols.**
19. **Code mobility is not required for distributed execution.**
20. **Cap'n Web-style object semantics are not Future's communication model.**
21. **Transport is an implementation detail.**
22. **Supervision remains the primary actor fault model.**
23. **Existing Future implementation is extended before new infrastructure is introduced.**
24. **Unresolved implementation details must be grounded in the actual repository before decisions are made.**
25. **Correctness and semantic compatibility take priority over premature optimization.**

---

# 28. Implementation Philosophy

The objective is **not** to build all of these systems inside Future.

The objective is to make Future's existing actor runtime capable of naturally growing into:

```text
local computation
      ↓
isolated computation
      ↓
distributed computation
      ↓
supervised computation
      ↓
concurrent workflows
      ↓
self-healing agents
      ↓
agent swarms
```

while retaining a small semantic core:

```text
Actor
+
Message
+
Address
+
Lifecycle
+
Supervision
+
Controllable computation
```

Everything else should remain composable around that core.

> **When uncertain, inspect Future first. Extend what exists. Add only what is necessary.**
