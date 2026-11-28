# Tasks

**Category:** Guide

Run named computations inside an actor and react when they settle

## Intent

An actor may coordinate several computations at once, such as model calls, tool
calls, timers, or retries. A task wraps one computation in a named handle. The
computation settles into a message, so the actor keeps its single message loop.

## Starting a task

```typescript
const agent = supervisor.spawn(async (self, msg, ctx) => {
  match(msg, {
    research: (m) => {
      ctx.task("deep-dive", async (signal) => fetchPaper(m.data.url, { signal }), {
        timeout: 30_000,
        retry: 2,
      });
    },
    cancel: (m) => ctx.abortTask(m.data.name),
    "task-settled": (m) => {
      const settled = m.data as { name: string; ok: boolean; value?: unknown };
      if (settled.ok) self.emit("summarize", { result: settled.value });
    },
    _: (m) => self.emit("error", { reason: m.msg }),
  });
});
```

`ctx.task(name, executor, options?)` registers the task, starts the lazy
executor, and returns it for direct await:

```typescript
const result = await ctx.task("quick", async () => 41);
if (result.isOk) println(result.value);
```

## Settling

When a task settles, the actor receives a `task-settled` message:

```typescript
type TaskSettled = {
  name: string;
  ok: boolean;
  value?: unknown;
  error?: string;
};
```

A failed task arrives as a message. It does not stop the actor.

## Naming and replacement

- A duplicate name replaces the earlier task and stops it first.
- `ctx.abortTask(name)` returns `true` when a running task was stopped.
- `terminate()` stops every task owned by the actor.

A worker actor's tasks run in the worker and stop with it. A local actor's tasks
run in the supervisor process and are stopped on termination.

## Options

`timeout`, `retry`, `delay`, `defer`, and `group` pass through to the underlying
`SuperPromise`. Stopping is cooperative: the executor must observe its signal.

## Constraints

- A worker actor's task results must be cloneable. A value which cannot be cloned becomes an error envelope.
- Task names are scoped to one actor.
- Tasks are not durable. A restarted actor starts with no tasks.

## Non-goals

- A global task registry
- Persistence across restarts
- Replacing supervision for uncaught failures

## See Also

- [Supervision](./supervision.md)
- [Request and Response](./request-response.md)
