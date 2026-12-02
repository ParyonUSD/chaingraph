/* eslint-disable @typescript-eslint/no-magic-numbers, @typescript-eslint/naming-convention */
import { readFileSync } from 'fs';

import type { TestFn } from 'ava';
import baseTest from 'ava';
import pg from 'pg';

// cspell:words authheads bigserial functiondef ordinality regproc
const test = baseTest as TestFn<{
  before: Snapshot;
  client: pg.Client;
  originalDefinition: unknown;
}>;
const host = process.env.CHAINGRAPH_E2E_POSTGRES_HOST ?? 'localhost';
const port = process.env.CHAINGRAPH_E2E_POSTGRES_PORT ?? '5432';
const migrations = new URL(
  '../../images/hasura/hasura-data/migrations/default/',
  import.meta.url
);
const readMigration = (name: string, direction: 'down' | 'up') =>
  readFileSync(new URL(`${name}/${direction}.sql`, migrations), 'utf8');
const singleWalk = '1791700000000_authchain_single_walk';
const schema = 'authchain_single_walk_test';

/**
 * The authchain definitions as the init migration creates them:
 * `collect_authchains`, `bitauth_view`, `authchain_view`,
 * `authchain_migrations_view` and `authchain_migration_transaction`.
 */
const initDefinitions = () => {
  const init = readMigration('1616195337538_init', 'up');
  return init.slice(
    init.indexOf('CREATE FUNCTION collect_authchains'),
    init.indexOf('CREATE FUNCTION transaction_identity_output')
  );
};

const longChainLinks = 2000;

/**
 * Transactions are named by label (hash = sha256 of the label). `add_chain`
 * adds an authbase `<label>-0` and `links` transactions after it, each
 * spending output 0 of the one before.
 */
const fixtures = /* sql */ `
CREATE FUNCTION pg_temp.h(label text) RETURNS bytea LANGUAGE sql IMMUTABLE
  AS $$ SELECT sha256(convert_to(label, 'UTF8')) $$;
CREATE FUNCTION pg_temp.add_tx(label text, spends text[],
  with_output_zero boolean DEFAULT true) RETURNS void LANGUAGE sql AS $$
  INSERT INTO transaction (hash) VALUES (pg_temp.h(label));
  INSERT INTO output (transaction_hash, output_index)
    SELECT pg_temp.h(label), 0 WHERE with_output_zero;
  INSERT INTO output (transaction_hash, output_index) VALUES (pg_temp.h(label), 1);
  INSERT INTO input (transaction_internal_id, input_index, outpoint_transaction_hash, outpoint_index)
    SELECT (SELECT internal_id FROM transaction WHERE hash = pg_temp.h(label)),
      s.ordinality - 1, pg_temp.h(s.spent), 0
    FROM unnest(spends) WITH ORDINALITY AS s(spent, ordinality);
$$;
CREATE FUNCTION pg_temp.add_chain(label text, links int) RETURNS void LANGUAGE sql AS $$
  SELECT pg_temp.add_tx(label || '-0', ARRAY[]::text[]);
  SELECT pg_temp.add_tx(label || '-' || i, ARRAY[label || '-' || (i - 1)])
    FROM generate_series(1, links) AS i ORDER BY i;
$$;
SELECT pg_temp.add_chain('zero', 0);
SELECT pg_temp.add_chain('one', 1);
SELECT pg_temp.add_chain('many', ${longChainLinks});
-- output 0 of the authbase spent by two transactions
SELECT pg_temp.add_chain('fork-at-base', 0);
SELECT pg_temp.add_tx('fork-at-base-x1', ARRAY['fork-at-base-0']);
SELECT pg_temp.add_tx('fork-at-base-x2', ARRAY['fork-at-base-x1']);
SELECT pg_temp.add_tx('fork-at-base-y1', ARRAY['fork-at-base-0']);
-- a fork after 400 links, with branches of 10 and 20 links
SELECT pg_temp.add_chain('fork-mid', 400);
SELECT pg_temp.add_tx('fork-mid-a1', ARRAY['fork-mid-400']);
SELECT pg_temp.add_tx('fork-mid-a' || i, ARRAY['fork-mid-a' || (i - 1)])
  FROM generate_series(2, 10) i ORDER BY i;
SELECT pg_temp.add_tx('fork-mid-b1', ARRAY['fork-mid-400']);
SELECT pg_temp.add_tx('fork-mid-b' || i, ARRAY['fork-mid-b' || (i - 1)])
  FROM generate_series(2, 20) i ORDER BY i;
-- a fork of a fork: three unspent authheads
SELECT pg_temp.add_chain('nested', 2);
SELECT pg_temp.add_tx('nested-a', ARRAY['nested-2']);
SELECT pg_temp.add_tx('nested-b', ARRAY['nested-2']);
SELECT pg_temp.add_tx('nested-a-x', ARRAY['nested-a']);
SELECT pg_temp.add_tx('nested-a-y', ARRAY['nested-a']);
-- a fork with one branch ending at a transaction without an output 0 row
SELECT pg_temp.add_chain('missing-output', 3);
SELECT pg_temp.add_tx('missing-output-x', ARRAY['missing-output-3'], false);
SELECT pg_temp.add_tx('missing-output-y', ARRAY['missing-output-3']);
-- a chain ending at a transaction without an output 0 row
SELECT pg_temp.add_chain('linear-missing-output', 2);
SELECT pg_temp.add_tx('linear-missing-output-3', ARRAY['linear-missing-output-2'], false);
-- two chains merging into one transaction
SELECT pg_temp.add_chain('merge-left', 3);
SELECT pg_temp.add_chain('merge-right', 2);
SELECT pg_temp.add_tx('merged-1', ARRAY['merge-left-3', 'merge-right-2']);
SELECT pg_temp.add_tx('merged-2', ARRAY['merged-1']);
-- an authbase without an output 0 row
SELECT pg_temp.add_tx('no-output-zero', ARRAY[]::text[], false);
`;

/**
 * Every transaction is used as an authbase, except most links of the long
 * chain (each would walk the rest of it), plus a hash that is not stored.
 */
const subjects = /* sql */ `
SELECT internal_id, hash FROM transaction
WHERE hash NOT IN (SELECT pg_temp.h('many-' || i) FROM generate_series(1, ${longChainLinks}) i
  WHERE i NOT IN (1, 1000, ${longChainLinks}))
UNION ALL SELECT -1, '\\x00'::bytea`;

const snapshotQueries = {
  authchainMigrationsView: /* sql */ `
SELECT authbase_internal_id::text, migration_index::text,
  migration_transaction_internal_id::text
FROM authchain_migrations_view
WHERE authbase_internal_id IN (SELECT internal_id FROM (${subjects}) s)
ORDER BY 1, 2, 3;`,
  authchainView: /* sql */ `
SELECT transaction_internal_id::text, encode(authhead_transaction_hash, 'hex') AS authhead,
  authchain_length, unspent_authhead
FROM authchain_view
WHERE transaction_internal_id IN (SELECT internal_id FROM (${subjects}) s)
ORDER BY 1, 2;`,
  bitauthView: /* sql */ `
SELECT internal_id::text, unspent_authhead, authchain_length,
  encode(authbase, 'hex') AS authbase, encode(authhead, 'hex') AS authhead,
  md5(authchain_hashes::text) AS hashes, md5(authchain_internal_ids::text) AS ids
FROM bitauth_view
WHERE internal_id IN (SELECT internal_id FROM (${subjects}) s)
ORDER BY 1, 6, 7;`,
  collectAuthchains: /* sql */ `
SELECT encode(s.hash, 'hex') AS authbase, encode(c.authhead, 'hex') AS authhead,
  md5(c.authchain_hashes::text) AS hashes, md5(c.authchain_internal_ids::text) AS ids,
  c.unspent_authhead
FROM (${subjects}) s, collect_authchains(s.hash) c
ORDER BY 1, 3, 4;`,
};
type Snapshot = { [name in keyof typeof snapshotQueries]: unknown[] };

// a pg.Client runs its queries one at a time, in the order they are sent
const snapshot = async (client: pg.Client) =>
  Object.fromEntries(
    await Promise.all(
      Object.entries(snapshotQueries).map(async ([name, query]) => [
        name,
        (await client.query(query)).rows,
      ])
    )
  ) as Snapshot;

/**
 * The first few rows that differ, per query, so a failure prints a short diff
 * instead of thousands of rows.
 */
const differences = (after: Snapshot, expected: Snapshot) => {
  const maximumReported = 5;
  return Object.fromEntries(
    Object.keys(snapshotQueries).map((name) => {
      const rowsAfter = after[name as keyof Snapshot];
      const rowsExpected = expected[name as keyof Snapshot];
      const rowCount = Math.max(rowsAfter.length, rowsExpected.length);
      const differing = Array.from({ length: rowCount }, (_, index) => index)
        .filter(
          (index) =>
            JSON.stringify(rowsAfter[index]) !==
            JSON.stringify(rowsExpected[index])
        )
        .slice(0, maximumReported)
        .map((index) => ({
          after: rowsAfter[index],
          expected: rowsExpected[index],
          index,
        }));
      return [name, differing];
    })
  );
};
const noDifferences = Object.fromEntries(
  Object.keys(snapshotQueries).map((name) => [name, []])
);

const definitionQuery = /* sql */ `
SELECT pg_get_functiondef('collect_authchains'::regproc) AS definition,
  obj_description('collect_authchains'::regproc, 'pg_proc') AS comment;`;

const shapeQuery = /* sql */ `
SELECT l AS label, count(c.authhead)::int AS authchains,
  array_agg(cardinality(c.authchain_hashes) ORDER BY cardinality(c.authchain_hashes))
    FILTER (WHERE c.authhead IS NOT NULL) AS lengths
FROM unnest($1::text[]) AS l
LEFT JOIN LATERAL collect_authchains(pg_temp.h(l)) c ON true
GROUP BY l ORDER BY l;`;

test.before(async (t) => {
  const client = new pg.Client({
    connectionString: `postgres://chaingraph:very_insecure_postgres_password@${host}:${port}/postgres`,
  });
  await client.connect();
  /**
   * Minimal stand-ins for the tables the authchain definitions read, in a
   * schema of their own, dropped in `after.always`. Each query commits on its
   * own: the e2e suite runs alongside on the same server, and its unspent
   * tracking job waits until every transaction id issued before its limits
   * has finished (in any database), so a write transaction held open for this
   * file's duration would keep tracking from starting there.
   */
  await client.query(/* sql */ `
SET statement_timeout = '60s';
DROP SCHEMA IF EXISTS ${schema} CASCADE;
CREATE SCHEMA ${schema};
SET search_path = ${schema};
CREATE TABLE transaction (internal_id bigserial PRIMARY KEY, hash bytea NOT NULL UNIQUE);
CREATE TABLE output (transaction_hash bytea, output_index bigint,
  PRIMARY KEY (transaction_hash, output_index));
CREATE TABLE input (transaction_internal_id bigint, input_index bigint,
  outpoint_transaction_hash bytea, outpoint_index bigint,
  PRIMARY KEY (transaction_internal_id, input_index));
CREATE INDEX spent_by_index ON input (outpoint_transaction_hash, outpoint_index);
`);
  await client.query(initDefinitions());
  await client.query(fixtures);
  await client.query('ANALYZE;');
  const before = await snapshot(client);
  const originalDefinition = (await client.query(definitionQuery)).rows;
  await client.query(readMigration(singleWalk, 'up'));
  t.context = { before, client, originalDefinition };
});

test.after.always(async (t) => {
  await t.context.client.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE;`);
  await t.context.client.end();
});

test.serial(
  '[e2e] authchain_single_walk: authchains of 0, 1 and many links, and forks',
  async (t) => {
    const labels = [
      'fork-at-base-0',
      'fork-mid-0',
      'fork-mid-200',
      'linear-missing-output-0',
      'many-0',
      'many-1000',
      'merge-left-0',
      'merge-right-0',
      'missing-output-0',
      'nested-0',
      'never-stored',
      'no-output-zero',
      'one-0',
      'zero-0',
    ];
    const shapes = await t.context.client.query(shapeQuery, [labels]);
    t.deepEqual(shapes.rows, [
      { authchains: 2, label: 'fork-at-base-0', lengths: [2, 3] },
      { authchains: 2, label: 'fork-mid-0', lengths: [411, 421] },
      { authchains: 2, label: 'fork-mid-200', lengths: [211, 221] },
      { authchains: 1, label: 'linear-missing-output-0', lengths: [4] },
      { authchains: 1, label: 'many-0', lengths: [longChainLinks + 1] },
      { authchains: 1, label: 'many-1000', lengths: [longChainLinks - 999] },
      { authchains: 1, label: 'merge-left-0', lengths: [6] },
      { authchains: 1, label: 'merge-right-0', lengths: [5] },
      { authchains: 2, label: 'missing-output-0', lengths: [5, 5] },
      { authchains: 3, label: 'nested-0', lengths: [4, 5, 5] },
      { authchains: 0, label: 'never-stored', lengths: null },
      { authchains: 0, label: 'no-output-zero', lengths: null },
      { authchains: 1, label: 'one-0', lengths: [2] },
      { authchains: 1, label: 'zero-0', lengths: [1] },
    ]);
  }
);

test.serial(
  '[e2e] authchain_single_walk: same rows as the init definitions',
  async (t) => {
    const { before, client } = t.context;
    const after = await snapshot(client);
    t.true(before.authchainMigrationsView.length > longChainLinks);
    t.deepEqual(differences(after, before), noDifferences);
  }
);

test.serial(
  '[e2e] authchain_single_walk: a chain that never forks skips the per-path walk',
  async (t) => {
    const plan = await t.context.client.query<{
      'QUERY PLAN': string;
    }>(/* sql */ `
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF)
SELECT * FROM collect_authchains(pg_temp.h('many-0'));`);
    const lines = plan.rows.map((row) => row['QUERY PLAN']);
    const recursiveUnions = lines.filter((line) =>
      line.includes('Recursive Union')
    );
    t.is(recursiveUnions.length, 2);
    t.is(
      recursiveUnions.filter((line) => line.includes('never executed')).length,
      1
    );
  }
);

test.serial(
  '[e2e] authchain_single_walk: down restores the init definition',
  async (t) => {
    const { before, client, originalDefinition } = t.context;
    await client.query(readMigration(singleWalk, 'down'));
    t.deepEqual((await client.query(definitionQuery)).rows, originalDefinition);
    t.deepEqual(differences(await snapshot(client), before), noDifferences);
    // up applies again after down
    await client.query(readMigration(singleWalk, 'up'));
    t.deepEqual(differences(await snapshot(client), before), noDifferences);
  }
);
