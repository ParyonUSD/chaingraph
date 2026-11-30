/* eslint-disable @typescript-eslint/no-magic-numbers, @typescript-eslint/naming-convention */
import { readdirSync, readFileSync } from 'fs';

import type { TestFn } from 'ava';
import baseTest from 'ava';
import pg from 'pg';

// cspell:words unserved
const test = baseTest as TestFn<{ client: pg.Client }>;
const host = process.env.CHAINGRAPH_E2E_POSTGRES_HOST ?? 'localhost';
const port = process.env.CHAINGRAPH_E2E_POSTGRES_PORT ?? '5432';
const connectionString = (database: string) =>
  `postgres://chaingraph:very_insecure_postgres_password@${host}:${port}/${database}`;
const testDatabase = 'chaingraph_unspent_output_unknown_node_test';
const migrations = new URL(
  '../../images/hasura/hasura-data/migrations/default/',
  import.meta.url
);
const readMigration = (name: string, direction: 'down' | 'up') =>
  readFileSync(new URL(`${name}/${direction}.sql`, migrations), 'utf8');
const unknownNodeGuard = '1791800000000_unspent_output_unknown_node';

/**
 * Two nodes: "served" is answered from the stored set, "unserved" exists but
 * is not registered for tracking (answered by the live per-node test).
 */
const fixtures = /* sql */ `
INSERT INTO node (internal_id, name, protocol_version, user_agent) VALUES (1, 'served', 70016, '/a/'), (2, 'unserved', 70016, '/b/');
-- one block accepted by both nodes holding the funding transaction; the rest in mempools
INSERT INTO block (internal_id, height, version, timestamp, hash, previous_block_hash, merkle_root, bits, nonce, size_bytes)
  VALUES (1, 1, 1, 1700000000, sha256('block-1'), '\\x00', '\\x00', 0, 0, 1000);
INSERT INTO transaction (internal_id, hash, version, locktime, size_bytes, is_coinbase)
  SELECT i, sha256(convert_to('tx-' || i, 'UTF8')), 2, 0, 200, false FROM generate_series(1, 4) i;
INSERT INTO block_transaction (block_internal_id, transaction_internal_id, transaction_index) VALUES (1, 1, 0);
INSERT INTO node_block (node_internal_id, block_internal_id, accepted_at) VALUES (1, 1, now()), (2, 1, now());
INSERT INTO node_transaction (node_internal_id, transaction_internal_id) VALUES (1, 2), (2, 3), (1, 4), (2, 4);
-- tx-1: four token outputs of category X; tx-2 (node 1) spends tx-1:0 and tx-1:1;
-- tx-3 (node 2) spends tx-1:2 and creates a bytecode-only output; tx-4 (both) creates one of each
INSERT INTO output (transaction_hash, output_index, value_satoshis, locking_bytecode, token_category, fungible_token_amount)
  SELECT sha256('tx-1'), i, 1000, '\\x76a914' || substring(sha256('lock-a') from 1 for 20) || '\\x88ac'::bytea, sha256('category-x'), 10 FROM generate_series(0, 3) i;
INSERT INTO output (transaction_hash, output_index, value_satoshis, locking_bytecode) VALUES
  (sha256('tx-2'), 0, 1500, '\\x76a914' || substring(sha256('lock-b') from 1 for 20) || '\\x88ac'::bytea),
  (sha256('tx-3'), 0, 900, '\\x76a914' || substring(sha256('lock-b') from 1 for 20) || '\\x88ac'::bytea),
  (sha256('tx-4'), 0, 700, '\\x76a914' || substring(sha256('lock-b') from 1 for 20) || '\\x88ac'::bytea);
INSERT INTO output (transaction_hash, output_index, value_satoshis, locking_bytecode, token_category, fungible_token_amount)
  VALUES (sha256('tx-4'), 1, 1000, '\\x76a914' || substring(sha256('lock-a') from 1 for 20) || '\\x88ac'::bytea, sha256('category-x'), 5);
INSERT INTO input (transaction_internal_id, input_index, outpoint_index, sequence_number, outpoint_transaction_hash, unlocking_bytecode) VALUES
  (2, 0, 0, 0, sha256('tx-1'), '\\x'), (2, 1, 1, 0, sha256('tx-1'), '\\x'), (3, 0, 2, 0, sha256('tx-1'), '\\x');
-- stored set as the tracking job leaves it, everything processed
UPDATE output SET unspent_node_ids = CASE
  WHEN transaction_hash = sha256('tx-1') AND output_index IN (0, 1) THEN '{2}'::integer[]
  WHEN transaction_hash = sha256('tx-1') AND output_index = 2 THEN '{1}'::integer[]
  WHEN transaction_hash = sha256('tx-1') THEN '{1,2}'::integer[]
  WHEN transaction_hash = sha256('tx-2') THEN '{1}'::integer[]
  WHEN transaction_hash = sha256('tx-3') THEN '{2}'::integer[]
  ELSE '{1,2}'::integer[] END;
UPDATE unspent_tracking_settings SET tracking_start_transaction_internal_id = 1, tracking_start_block_internal_id = 1, backfill_complete = true;
INSERT INTO unspent_tracking_settings (id, tracking_start_transaction_internal_id, tracking_start_block_internal_id, backfill_complete)
  SELECT true, 1, 1, true WHERE NOT EXISTS (SELECT 1 FROM unspent_tracking_settings);
INSERT INTO unspent_tracking_progress (partition_index, partition_count, input_transaction_internal_id, block_internal_id, consumed_event_id, backfill_transaction_internal_id, backfill_prefix)
  VALUES (0, 1, 4, 1, 0, 1, 65536);
-- node 1's per-node indexes are valid; node 2 is not registered
INSERT INTO unspent_tracking_nodes (node_internal_id, ready_after_event_id) VALUES (1, 0);
SELECT unspent_tracking_build_root();
`;

const names = ['served', 'unserved', 'no-such-node'];
const modes = ['auto', 'hash', 'probe', 'live'];
const filters = {
  bytecode: /* sql */ `u.locking_bytecode = '\\x76a914' || substring(sha256('lock-b') from 1 for 20) || '\\x88ac'::bytea`,
  category: /* sql */ `u.token_category = sha256('category-x')`,
  none: 'true',
};

const setMode = async (client: pg.Client, mode: string) =>
  client.query(
    mode === 'auto'
      ? 'RESET chaingraph.unspent_read_mode;'
      : `SET chaingraph.unspent_read_mode = '${mode}';`
  );

/**
 * Every name, read mode and filter, one query after another.
 */
const answers = async (client: pg.Client) => {
  const cases = names.flatMap((name) =>
    modes.flatMap((mode) =>
      Object.entries(filters).map(([filter, condition]) => ({
        condition,
        filter,
        mode,
        name,
      }))
    )
  );
  const rows = await cases.reduce<Promise<string[]>>(
    async (chain, { condition, filter, mode, name }) => {
      const done = await chain;
      await setMode(client, mode);
      const result = await client.query<{ outpoint: string }>(
        /* sql */ `
SELECT encode(u.transaction_hash, 'hex') || ':' || u.output_index AS outpoint
FROM unspent_output($1) u WHERE ${condition} ORDER BY 1;`,
        [name]
      );
      return [
        ...done,
        `${name} ${mode} ${filter}: ${result.rows
          .map((row) => row.outpoint)
          .join(' ')}`,
      ];
    },
    Promise.resolve([])
  );
  await setMode(client, 'auto');
  return rows;
};

interface PlanNode {
  'Actual Loops'?: number;
  Plans?: PlanNode[];
  'Relation Name'?: string;
}
const outputScanLoops = (node: PlanNode): number[] => [
  ...(node['Relation Name'] === 'output' ? [node['Actual Loops'] ?? 0] : []),
  ...(node.Plans ?? []).flatMap(outputScanLoops),
];

/**
 * How many times each scan of `output` ran for an unknown node name, with a
 * category filter and with a bytecode-only filter.
 */
const unknownNameOutputScans = async (client: pg.Client) =>
  [filters.category, filters.bytecode].reduce<Promise<number[][]>>(
    async (chain, condition) => {
      const done = await chain;
      const result = await client.query<{
        'QUERY PLAN': [{ Plan: PlanNode }];
      }>(/* sql */ `
EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF)
SELECT * FROM unspent_output('no-such-node') u WHERE ${condition};`);
      return [...done, outputScanLoops(result.rows[0]!['QUERY PLAN'][0].Plan)];
    },
    Promise.resolve([])
  );

test.before(async (t) => {
  const admin = new pg.Client({
    connectionString: connectionString('postgres'),
  });
  await admin.connect();
  await admin.query(`DROP DATABASE IF EXISTS ${testDatabase};`);
  await admin.query(`CREATE DATABASE ${testDatabase};`);
  await admin.end();
  const client = new pg.Client({
    connectionString: connectionString(testDatabase),
  });
  await client.connect();
  // as in production: JIT compiling the large query root costs about 0.6 s a call
  await client.query('SET jit = off;');
  const earlier = readdirSync(migrations)
    .filter((name) => name < unknownNodeGuard)
    .sort((a, b) => a.localeCompare(b));
  await earlier.reduce<Promise<unknown>>(
    async (chain, name) =>
      chain.then(async () => client.query(readMigration(name, 'up'))),
    Promise.resolve()
  );
  await client.query(fixtures);
  t.context.client = client;
});

test.after.always(async (t) => {
  await t.context.client.end();
  const admin = new pg.Client({
    connectionString: connectionString('postgres'),
  });
  await admin.connect();
  await admin.query(`DROP DATABASE IF EXISTS ${testDatabase};`);
  await admin.end();
});

test.serial(
  '[e2e] unspent_output_unknown_node: an unknown name reads no output, known nodes answer as before',
  async (t) => {
    const { client } = t.context;
    const served = await client.query<{ name: string; serves: boolean }>(
      /* sql */ `
SELECT n AS name, unspent_tracking_serves_node(n) AS serves
FROM unnest($1::text[]) AS n ORDER BY 1;`,
      [names]
    );
    t.deepEqual(served.rows, [
      { name: 'no-such-node', serves: false },
      { name: 'served', serves: true },
      { name: 'unserved', serves: false },
    ]);
    const before = await answers(client);
    t.true(
      before.some(
        (row) => row.startsWith('served hash category: ') && row.length > 30
      )
    );
    t.true(
      before.some(
        (row) => row.startsWith('unserved auto none: ') && row.length > 30
      )
    );
    // without the guard, the live per-node test reads every matching output
    const scansBefore = await unknownNameOutputScans(client);
    t.true(scansBefore.every((loops) => loops.some((count) => count > 0)));

    await client.query(readMigration(unknownNodeGuard, 'up'));
    t.deepEqual(await answers(client), before);
    t.deepEqual(
      (await client.query(`SELECT * FROM unspent_output('no-such-node');`))
        .rows,
      []
    );
    const scansAfter = await unknownNameOutputScans(client);
    t.true(scansAfter.every((loops) => loops.every((count) => count === 0)));

    await client.query(readMigration(unknownNodeGuard, 'down'));
    t.deepEqual(await answers(client), before);
    t.deepEqual(await unknownNameOutputScans(client), scansBefore);
    await client.query(readMigration(unknownNodeGuard, 'up'));
    t.deepEqual(await answers(client), before);
  }
);
