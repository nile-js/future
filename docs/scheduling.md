# Scheduling

Run work on intervals, at specific timestamps, or on cron expressions

## Timers

The scheduler stays separate from actors so scheduled callbacks can dispatch normal Future work:

```typescript
import { createScheduler } from "@nilejs/future";

const scheduler = createScheduler();

scheduler.every("1m", () => supervisor.send(worker, "tick"));
scheduler.at(Date.now() + 5_000, () => supervisor.send(worker, "once"));
```

- `every(interval, handler)` accepts milliseconds or a human duration string (`"500ms"`, `"5s"`, `"1m"`, `"1h"`, `"1d"`) and schedules the next run after each handler completes.
- `at(when, handler)` runs once; a past timestamp runs on the next tick.

Both return a job handle with `id` and `cancel()`.

## Cron schedules

```typescript
const job = scheduler.cron(
  "0 9 * * MON",
  () => {
    supervisor.send(worker, "weekly-report");
  },
  { timezone: "America/New_York" },
);
```

- Standard 5-field expressions (minute, hour, day of month, month, day of week) and 6-field expressions with leading seconds are supported.
- Omit `timezone` to use the runtime's local time zone.
- Overlapping runs are skipped automatically while a previous run is still active.

## Managing jobs

```typescript
scheduler.cancel(job.id); // true when the job existed
scheduler.stop();         // stops every job
scheduler.size();         // active job count
```

## Error behavior

- Invalid intervals throw `RangeError`.
- Invalid cron expressions throw `Error`.
- Calling `every`, `at`, or `cron` after `stop()` throws.
- Errors thrown inside a job handler are ignored so future runs continue on schedule.

## Constraints

- Jobs live in memory and are not persisted across process restarts.
- Each scheduler is local to one runtime.
- Active timers do not keep the process alive on their own.

## See Also

- [Tasks](./tasks.md)
- [Messaging](./messaging.md)
- [Persistence](./persistence.md)
