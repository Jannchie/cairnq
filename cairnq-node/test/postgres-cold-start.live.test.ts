/**
 * Concurrent cold start on Postgres. Skipped unless CAIRNQ_TEST_PG_DSN is set.
 *
 * An API and its workers starting together on a database nothing has ever
 * connected to. Before the cold-start lock, `create table if not exists` for
 * the migration ledger raced: the losers failed on the catalog's unique index
 * and their connect() threw — 13 runs of 40 with eight processes. With
 * `schema`, `create schema if not exists` loses the same race one step earlier.
 *
 * The SQLite twin of this is in migrations.test.ts; the Python twin in
 * tests/test_migration_concurrency.py.
 */
import { afterAll, describe, expect, it } from "vitest";
import pg from "pg";

import { CairnQ } from "../src/index.js";
import { loadMigrations } from "../src/sql.js";

const DSN = process.env.CAIRNQ_TEST_PG_DSN;
const suite = DSN ? describe : describe.skip;
// A database of its own, recreated per round: the race only exists where the
// ledger does not, so it cannot share one with any other suite.
const DATABASE = "cairnq_cold_start_node";
const COLD_DSN = DSN ? Object.assign(new URL(DSN), { pathname: `/${DATABASE}` }).toString() : "";

async function admin<T>(dsn: string, fn: (pool: pg.Pool) => Promise<T>): Promise<T> {
  const pool = new pg.Pool({ connectionString: dsn });
  try {
    return await fn(pool);
  } finally {
    await pool.end();
  }
}

suite("postgres concurrent cold start", () => {
  afterAll(() =>
    admin(DSN!, (pool) => pool.query(`drop database if exists ${DATABASE} with (force)`)),
  );

  for (const schema of [undefined, "cairnq_cold"]) {
    it(`brings up eight stores at once (${schema ?? "default schema"})`, async () => {
      // Several rounds, because one round can get lucky.
      for (let round = 0; round < 4; round++) {
        await admin(DSN!, async (pool) => {
          await pool.query(`drop database if exists ${DATABASE} with (force)`);
          await pool.query(`create database ${DATABASE}`);
        });
        // Each client has a pool of its own, so they contend exactly as
        // separate processes would.
        const clients = Array.from({ length: 8 }, () => CairnQ.postgres(COLD_DSN, { schema }));
        try {
          await Promise.all(clients.map((c) => c.connect()));
          const task = await clients[0].submit("job", { v: 1 });
          expect((await clients[7].get(task.id))?.payload).toEqual({ v: 1 });
        } finally {
          await Promise.all(clients.map((c) => c.close().catch(() => undefined)));
        }

        const table = schema ? `"${schema}".cairnq_migrations` : "cairnq_migrations";
        const applied = await admin(COLD_DSN, (pool) => pool.query(`select name from ${table}`));
        expect(applied.rows.map((r) => r.name).sort()).toEqual(
          loadMigrations("postgres").map((m) => m.name),
        );
      }
    }, 120_000);
  }
});
