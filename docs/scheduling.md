# Scheduling

**Category:** Guide

Run work on an interval, at a time, or on a cron expression

## Intent

Some work runs on a clock: periodic maintenance, delayed jobs, or scheduled
workflows. The scheduler is separate from actors. A scheduled handler starts
normal Future work, such as sending a message or starting an actor task.

## Timers

```typescript
import { createScheduler } from "@nilejs/future";

const scheduler = createScheduler();

scheduler.every(60_000, () => supervisor.send(worker, "tick"));
scheduler.at(Date.now() + 5_000, () => supervisor.send(worker, "once"));
```

- `every(ms, handler)` runs again after each handler finishes.
- `at(when, handler)` runs once. A past time runs on the next tick.

Both return a job with `cancel()`.

## Cron

```typescript
const job = scheduler.cron("0 9 * * MON", () => {
  supervisor.send(worker, "weekly-report");
}, { timezone: "America/New_York" });
```

The expression has five fields: minute, hour, day of month, month, and day of
week. A sixth leading field adds seconds. Names and ranges are supported.

`timezone` uses the standard time zone database. Without it, the runtime's time
zone applies. `noOverlap` behavior is on: a run is skipped while the previous run
is still active.

## Managing jobs

```typescript
scheduler.cancel(job.id); // true when the job existed
scheduler.stop();         // stops every job
scheduler.size();         // current job count
```

Invalid intervals and invalid cron expressions throw when you register them.
Errors thrown by a handler do not stop the schedule.

## Constraints

- Jobs live in the process. They are not durable and do not survive a restart.
- A scheduler belongs to one runtime. It does not coordinate across nodes.
- A handler runs in the process which created the scheduler.
- Timer callbacks do not keep the process alive on their own.

## Failure modes

- An invalid interval throws `RangeError`.
- An invalid cron expression throws an `Error`.
- A throwing handler is ignored by the scheduler, so later runs still happen.
- Using a stopped scheduler throws.

## Non-goals

- Distributed scheduling
- Persisted jobs
- Workflow recovery

## See Also

- [Tasks](./tasks.md)
- [Request and Response](./request-response.md)
- [Persistence](./persistence.md)
