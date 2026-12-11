import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { randomUUID } from 'node:crypto';
import { Pool } from 'pg';
import { createPostgresBackend, IQueueBackend, JobJson } from '../../src';
import { getPostgresUrl } from './utils/postgres-url';

describe('PostgreSQL reliability', () => {
  const url = getPostgresUrl();
  const schema = 'bullmq_reliability_test';
  let pool: Pool;

  const makeJob = (over: Partial<JobJson> = {}): JobJson =>
    ({
      id: '',
      name: 'test-job',
      data: '{}',
      opts: { attempts: 1 },
      progress: 0,
      attemptsMade: 0,
      attemptsStarted: 0,
      timestamp: Date.now(),
      failedReason: '',
      returnvalue: 'null',
      stalledCounter: 0,
      ...over,
    }) as JobJson;

  const newBackend = (): IQueueBackend =>
    createPostgresBackend(`reliability-${randomUUID()}`, {
      connection: { connectionString: url, schema, migrate: true },
    });

  beforeAll(async () => {
    pool = new Pool({ connectionString: url });
    await pool.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
  });

  afterAll(async () => {
    await pool.end();
  });

  it('serializes concurrent upserts of one scheduler', async () => {
    const queue = `scheduler-race-${randomUUID()}`;
    const backends = [0, 1, 2].map(() =>
      createPostgresBackend(queue, {
        connection: { connectionString: url, schema, migrate: true },
      }),
    );
    try {
      await Promise.all(backends.map(backend => backend.waitUntilReady()));

      await Promise.all(
        backends.map(backend =>
          backend.addJobScheduler(
            'daily',
            Date.now() + 60_000,
            '{}',
            {},
            {
              name: 'settle',
              every: 60_000,
            },
            { jobId: '' } as any,
          ),
        ),
      );

      const { rows } = await pool.query<{ count: number }>(
        `SELECT COUNT(*)::int AS count
           FROM "${schema}".job
          WHERE queue = $1 AND scheduler_id = 'daily'`,
        [queue],
      );
      expect(rows[0].count).toBe(1);
    } finally {
      await Promise.all(backends.map(backend => backend.close()));
      await pool.query(`DELETE FROM "${schema}".job WHERE queue = $1`, [queue]);
      await pool.query(`DELETE FROM "${schema}".scheduler WHERE queue = $1`, [
        queue,
      ]);
    }
  });

  it('promotes due jobs in due order behind jobs already waiting', async () => {
    const backend = newBackend();
    try {
      await backend.waitUntilReady();
      const token = randomUUID();
      const timestamp = Date.now();
      const dueLast = await backend.addJob(
        makeJob({ delay: 60, timestamp }),
        '',
      );
      const dueFirst = await backend.addJob(
        makeJob({ delay: 20, timestamp }),
        '',
      );
      const waiting = await backend.addJob(makeJob(), '');

      await new Promise(resolve =>
        setTimeout(resolve, Math.max(0, timestamp + 100 - Date.now())),
      );

      const claimed: string[] = [];
      for (let i = 0; i < 3; i++) {
        const [, id] = await backend.moveToActive(token);
        claimed.push(id as string);
      }
      expect(claimed).toEqual([waiting, dueFirst, dueLast]);
    } finally {
      await backend.close();
    }
  });

  it('promotes at most 1000 due jobs per moveToActive call', async () => {
    const queue = `reliability-limit-${randomUUID()}`;
    const limited = createPostgresBackend(queue, {
      connection: { connectionString: url, schema, migrate: true },
    });
    try {
      await limited.waitUntilReady();
      const now = Date.now();
      await pool.query(
        `INSERT INTO "${schema}".job
           (queue, id, seq, name, state, data, opts, priority, delay_ms,
            max_attempts, added_at_ms, process_at_ms)
         SELECT $1, 'due-' || g, g, 'test-job', 'delayed', '{}'::jsonb,
                '{}'::jsonb, 0, 0, 1, $2::bigint, $2::bigint - 1
           FROM generate_series(1, 1001) AS g`,
        [queue, now],
      );

      await limited.moveToActive(randomUUID());
      const { rows } = await pool.query<{ count: number }>(
        `SELECT COUNT(*)::int AS count
           FROM "${schema}".job
          WHERE queue = $1 AND state = 'delayed'`,
        [queue],
      );
      expect(rows[0].count).toBe(1);
    } finally {
      await limited.close();
      await pool.query(`DELETE FROM "${schema}".job WHERE queue = $1`, [queue]);
    }
  });
});
