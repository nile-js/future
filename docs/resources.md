# Resources

Expose validated main-thread services to actors with automatic cleanup on shutdown

## Defining resources

Actors run in isolated threads and cannot hold database pools or file descriptors directly. Declare shared services under `resources` when creating a supervisor; actors call them through `ctx.resources.<name>.<method>(args)`:

```typescript
import { createSupervisor } from "@nilejs/future";
import { z } from "zod";

type SqlQuery = { readonly sql: string };

const supervisor = createSupervisor({
  resources: {
    database: {
      query: {
        input: z.object({ sql: z.string() }),
        output: z.array(z.unknown()),
        handler: async (args) => {
          const { sql } = args as SqlQuery;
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

Resource methods can be either a plain function shorthand (`get: (args) => ...`) or a structured config with optional Zod `input` and `output` schemas:

```typescript
type ResourceMethodConfig = {
  readonly input?: ZodType;
  readonly output?: ZodType;
  readonly handler: (args: unknown) => unknown | Promise<unknown>;
};
```

- When `input` is declared, invalid arguments are rejected before your handler runs.
- When `output` is declared, return values are checked before reaching the actor.
- Enable [Capabilities](./capabilities.md) (`capabilities: { enforce: true }`) to control which actors may call which resource methods.

## Cleanup hooks (`release`)

Define an optional `release` hook on any resource namespace to close connections, flush buffers, or free handles. `release` is reserved for internal shutdown cleanup:

- Actors cannot invoke `ctx.resources.<name>.release()`. Attempting to call it as a resource method fails immediately.
- Individual `actor.stop()` calls do not run `release`, keeping shared pools open for every remaining actor.
- Calling `await supervisor.shutdown()` stops all active actors first so in-flight work cannot hit a closed handle, then invokes every resource's `release()` hook internally once in registration order.
- If one `release()` hook throws or rejects, the supervisor contains the failure and still runs `release()` on every remaining resource.

```typescript
const supervisor = createSupervisor({
  resources: {
    database: {
      query: {
        input: z.object({ sql: z.string() }),
        output: z.array(z.unknown()),
        handler: async (args) => await db.query((args as SqlQuery).sql),
      },
      // Called internally by supervisor.shutdown() after all actors stop
      release: async () => {
        await db.close();
        await pool.end();
      },
    },
  },
});

await supervisor.shutdown();
```

## See Also

- [Capabilities](./capabilities.md)
- [Supervision](./supervision.md)
- [Architecture](./architecture.md)
