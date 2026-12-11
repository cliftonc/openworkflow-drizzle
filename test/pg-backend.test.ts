import {
  BackendDrizzlePg,
  createPgTables,
  type DrizzlePgDatabase,
} from "../src/index.js";
import { createPgSchema, ignoreNotice, POSTGRES_URL } from "./support.js";
import { sql } from "drizzle-orm";
import { drizzle as drizzleNodePostgres } from "drizzle-orm/node-postgres";
import { drizzle as drizzlePostgresJs } from "drizzle-orm/postgres-js";
import { randomUUID } from "node:crypto";
import { testBackend } from "openworkflow/testing";
import { Pool } from "pg";
import postgres from "postgres";
import { afterAll, describe } from "vitest";

interface Connection {
  db: DrizzlePgDatabase;
  close: () => Promise<void>;
}

/**
 * Drivers to run the suite on. node-postgres returns `{ rows }` from
 * `execute()`, as Neon's Pool does; postgres.js returns the rows themselves.
 */
const drivers: Record<string, () => Connection> = {
  "postgres.js": () => {
    const client = postgres(POSTGRES_URL, { onnotice: ignoreNotice });
    return { db: drizzlePostgresJs({ client }), close: () => client.end() };
  },
  "node-postgres": () => {
    const client = new Pool({ connectionString: POSTGRES_URL });
    return { db: drizzleNodePostgres({ client }), close: () => client.end() };
  },
};

describe.each(
  Object.keys(drivers).flatMap((driver) =>
    ["", "ow_"].map((prefix) => [driver, prefix] as const),
  ),
)('BackendDrizzlePg (%s, prefix: "%s")', (driver, prefix) => {
  const schema = `openworkflow_drizzle_${randomUUID().replaceAll("-", "")}`;
  // safety: every driver key above has a factory.
  const { db, close } = drivers[driver]!();
  const tables = createPgTables({ prefix, schema });
  const schemaReady = createPgSchema(db, tables);

  afterAll(async () => {
    await db.execute(sql.raw(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`));
    await close();
  });

  testBackend({
    setup: async () => {
      await schemaReady;
      return new BackendDrizzlePg({
        db,
        tables,
        namespaceId: randomUUID(),
      });
    },
    teardown: async (backend) => {
      await backend.stop();
    },
  });
});
