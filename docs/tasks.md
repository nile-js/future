# Tasks

Run named async computations inside an actor and react to outcomes through its mailbox

## Starting a task

An actor often coordinates several async operations at once, such as API calls, tool runs, or retries. `ctx.task(name, executor, options?)` runs a named computation inside the actor and broadcasts a `task-settled` message to the actor's subscribers when it finishes, keeping the actor non-blocking:

```typescript
type ResearchJob = { readonly url: string };
type CancelJob = { readonly name: string };

const agent = supervisor.spawn(async (self, msg, ctx) => {
  ctx.match(msg, {
    research: (m) => {
      const { url } = m.data as ResearchJob;
      ctx.task("deep-dive", async (signal) => fetchPaper(url, { signal }), {
        timeout: 30_000,
        retry: 2,
      });
    },
    cancel: (m) => {
      const { name } = m.data as CancelJob;
      ctx.stopTask(name);
    },
    _: (m) => self.send("error", { reason: m.msg }),
  });
});

agent.on("msg", (msg) => {
  match(msg, {
    "task-settled": (m) => {
      const settled = m.data as TaskSettled;
      if (settled.ok) {
        println("Task completed:", settled.name, settled.value);
      }
    },
    _: () => {},
  });
});
```

`ctx.task` also returns the `SuperPromise` so you can await it directly inside the actor when you want the result inline:

```typescript
const result = await ctx.task("quick", async () => 41);
if (result.isOk) {
  self.send("computed", { value: result.value });
}
```

## Settlement messages

When a task finishes, subscribers receive a `task-settled` message with this `data` shape:

```typescript
type TaskSettled = {
  readonly name: string;
  readonly ok: boolean;
  readonly value?: unknown;
  readonly error?: string;
};
```

A failed task arrives as a message (`ok: false`). It never crashes the actor.

## Replacing and stopping tasks

- Starting a task with an existing `name` stops the previous task first.
- `ctx.stopTask(name)` stops a running task and returns `true` if one was active.
- Stopping the actor (`actor.stop()` or `ctx.stop()`) aborts every task it owns.

## Options

`timeout`, `retry`, `delay`, `defer`, and `group` forward to `SuperPromise`. Stopping is cooperative: observe the `AbortSignal` passed to your executor.

## Constraints

- Task return values must be cloneable; non-cloneable values settle as `ok: false`.
- Task names are scoped to one actor.
- Tasks live in memory; a restarted actor starts with an empty task table.

## See Also

- [Supervision](./supervision.md)
- [Messaging](./messaging.md)
- [Scheduling](./scheduling.md)
