# Resources

Expose validated main-thread services to actors with automatic cleanup on shutdown

## Defining resources

Actors run in isolated threads and cannot hold database pools or file descriptors directly. Declare shared services under `resources` when creating a supervisor; actors call them through `ctx.resources.<name>.<method>(args)`:

```typescript
import { createSupervisor } from "@nilejs/future";
import { z } from "zod";

const supervisor = createSupervisor({
  resources: {
    database: {
      query: {
        input: z.object({ sql: z.string() }),
        output: z.array(z.unknown()),
        handler: async (args) => {
          const { sql } = args as { sql: string };
          return await db.query(sql);
        },
      },
      release: async () => {
        await db.close();
      },
    },
  },
});

const reader = supervisor.spawn(async (self, _msg, ctx) => {
  const rows = await ctx.resources.database.query({ sql: "SELECT 1" });
  self.send("rows", { rows });
});
```

## Boundary validation

Every resource method declares input and output validation schemas:

```typescript
type ResourceMethodConfig = {
  readonly input: ZodTypeAny;
  readonly output: ZodTypeAny;
  readonly handler: (args: unknown) => unknown | Promise<unknown>;
};
```

- Invalid arguments are rejected before your handler runs.
- Return values are checked against `output` before reaching the actor.
- Enable [Capabilities](./capabilities.md) (`capabilities: { enforce: true }`) to control which actors may call which resource methods.

## Cleanup hooks

Define an optional `release` hook on any resource namespace. Calling `await supervisor.shutdown()` runs every `release` hook once and then stops all actors:

```typescript
const supervisor = createSupervisor({
  resources: {
    database: {
      query: {
        input: z.object({ sql: z.string() }),
        output: z.array(z.unknown()),
        handler: async (args) => await db.query((args as { sql: string }).sql),
      },
      release: async () => {
        await db.close();
        await pool.end();
      },
    },
  },
});

await supervisor.shutdown();
```

`release` runs once at supervisor shutdown; individual actor stops leave shared pools open for remaining actors.

## See Also

- [Capabilities](./capabilities.md)
- [Supervision](./supervision.md)
- [Architecture](./architecture.md)
