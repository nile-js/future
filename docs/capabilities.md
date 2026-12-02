# Capabilities

Give an actor narrow authority over resources and delegate it explicitly

## Creating and granting

Create a capability naming one resource, an optional method list, and optional bounds, then grant it when spawning the actor:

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

Enforcement is off by default. Turn it on with `capabilities: { enforce: true }`. With enforcement enabled, a resource call runs only when the actor holds a matching capability.

## Fields

| Field | Meaning |
|---|---|
| `resource` | Resource name, or `"*"` for every resource |
| `methods` | Allowed methods; omit for every method |
| `expiresAt` | Last timestamp when the capability is usable |
| `maxUses` | Maximum number of resource calls allowed |
| `transferable` | Whether the holder may transfer it (defaults to `true`) |
| `shareable` | Whether the holder may share it (defaults to `true`) |

## Sharing, transferring, and extending

Inside an actor body, pass authority to another actor on the same supervisor or derive a narrower capability:

```typescript
await ctx.capabilities.share(capability, otherActor);
await ctx.capabilities.transfer(capability, otherActor);
const narrower = await ctx.capabilities.extend(capability, { maxUses: 10 });
```

- `share` grants the target access while the sender keeps it.
- `transfer` moves authority to the target and removes it from the sender.
- `extend` derives a new capability from one the actor holds.

Extension only narrows authority. A derived capability can never switch resources, add methods absent from the source, extend past the source expiry, exceed remaining uses, or enable sharing or transfer disabled on the source. Source and derived capabilities draw from the same remaining use budget.

## Limits and scope

- Uses decrement on each resource call; a capability with zero uses left cannot be used.
- Expiry is checked before every call.
- Stopping an actor releases every capability it held.
- Capabilities govern resources on one supervisor. Cross-node traffic uses the cluster secret. See [Clusters and Transport](./transport.md).

## Error categories

| Category | Meaning |
|---|---|
| `AUTH_FAILED` | The actor does not hold the capability, sharing or transfer is disabled, no uses remain, or extension widens authority |
| `CLUSTER_MISMATCH` | The target actor belongs to another supervisor |
| `UNKNOWN_ADDRESS` | The target actor does not exist |

A denied resource call rejects with a message naming the resource and method.

## See Also

- [Resources](./resources.md)
- [Addressing](./addressing.md)
- [Clusters and Transport](./transport.md)
