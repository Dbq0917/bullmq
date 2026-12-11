# Idempotent jobs

In order to take advantage of [the ability to retry failed jobs](../guide/retrying-failing-jobs.md), your jobs should be designed with failure in mind.

This means that it should not make a difference to the final state of the system if a job successfully completes on its first attempt, or if it fails initially and succeeds when retried. This is called _Idempotence_.

To achieve this behaviour, your jobs should be as atomic and simple as possible. Performing many different actions \(such as database updates, API calls, ...\) at once makes it hard to keep track of the process flow and, if needed, rollback partial progress when an exception occurs.

Simpler jobs also means simpler debugging, identifying bottlenecks, etc.

If necessary, split complex jobs [as described in the flow pattern](flows.md).

## Exactly-once effects

BullMQ delivers jobs at least once. Retrying a failed or stalled job is
therefore safe only when the side effect is idempotent; the queue cannot know
whether an external payment succeeded just before its response timed out.

Use a stable business key as the job id, and make the downstream operation
deduplicate on that same key in the same transaction that records the effect:

```ts
await queue.add(
  'charge',
  { paymentId },
  {
    jobId: `charge:${paymentId}`,
    attempts: 4,
    backoff: { type: 'exponential', delay: 1000 },
  },
);

// Processor: the unique key is the idempotency boundary.
await db.query(
  `INSERT INTO charges (payment_id, amount)
   VALUES ($1, $2)
   ON CONFLICT (payment_id) DO NOTHING`,
  [paymentId, amount],
);
```

The same rule applies to scheduled settlement: register one scheduler id for
the settlement (for example `upsertJobScheduler('daily-settlement', ...)`) on
every worker, not one id per process. Workers advance each other's scheduler,
so the same period is produced once even when several instances start at the
same time.
