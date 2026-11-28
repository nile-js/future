# Capabilities

**Category:** Guide

Give an actor narrow authority over resources and pass it on deliberately

## Intent

An actor should use only the resources you allow. A capability names one
resource, an optional set of methods, and optional limits. You grant
capabilities at spawn time. The runtime checks them before a resource call runs
when enforcement is on.

## Creating and granting

```typescript
import { createCapability, createSupervisor } from "@nilejs/future";

const readDb = createCapability({
  resource: "db",
  methods: ["query"],
  maxUses: 100,
});

const supervisor = createSupervisor({
  resources,
  capabilities: { enforce: true },
});

const reader = supervisor.spawn(handler, {
  name: "reader",
  capabilities: [readDb],
});
```

Enforcement is off by default. Turn it on with
`capabilities: { enforce: true }`. With enforcement on, a resource call succeeds
only when the actor holds a matching capability.

## Fields

| Field | Meaning |
|---|---|
| `resource` | Resource name, or `"*"` for every resource |
| `methods` | Allowed methods. Omit for every method |
| `expiresAt` | Last time the capability is usable |
| `maxUses` | Number of resource calls allowed |
| `transferable` | Whether the holder may transfer it. Defaults to `true` |
| `shareable` | Whether the holder may share it. Defaults to `true` |

## Sharing, transferring, and extending

```typescript
await ctx.capabilities.share(capability, otherActor);
await ctx.capabilities.transfer(capability, otherActor);
const narrower = await ctx.capabilities.extend(capability, { maxUses: 10 });
```

- `share` gives another actor access. Both keep it.
- `transfer` moves authority. The sender loses it.
- `extend` derives a new capability from one the actor holds.

Extension only narrows. The derived capability cannot:

- change a named resource to a different resource, or add methods not in the source
- extend past the source expiry
- take more uses than the source has left
- enable transfer or share when the source disabled it

A derived capability draws its uses from the source budget. Source and derived
together never allow more calls than the source had left.

## Limits

- Uses are spent per resource call. A capability with no uses left is unusable.
- Expiry is checked on every call.
- Ending an actor drops the capabilities it held.

## Scope

Capabilities govern resources on one supervisor. An actor cannot share a
capability with an actor on another supervisor. Remote traffic uses the cluster
secret for connection and message trust. See [Clusters and Transport](./transport.md).

## Failure modes

| Code | Meaning |
|---|---|
| `auth_failed` | The actor does not hold the capability, the capability is not shareable or transferable, the capability has no uses left, or the extension widens authority |
| `cluster_mismatch` | The target actor belongs to another supervisor |
| `unknown_address` | The target actor does not exist |

A denied resource call rejects with a message naming the resource and method.

## Non-goals

- Per-actor authority over remote messages
- A global capability registry
- Borrowing and exclusive access rules

## See Also

- [Resources](./resources.md)
- [Addressing](./addressing.md)
- [Clusters and Transport](./transport.md)
