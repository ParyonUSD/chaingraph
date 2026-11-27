-- Authchains are computed on request by walking the spends of output 0 from
-- the authbase. The walk carries only each link's depth, so its cost grows
-- with the length of the chain. When the walk never forks (one link per depth:
-- every chain on a single network, and every mempool without a conflicting
-- spend), the one path is read off the walk in depth order. When an output 0
-- has more than one spender (different nodes, or a mempool against a block),
-- the paths are collected with one array per path, so each unspent authhead
-- gets its own row.
CREATE OR REPLACE FUNCTION collect_authchains (authbase_transaction_hash bytea)
  RETURNS TABLE(authhead bytea, authchain_hashes bytea[], authchain_internal_ids bigint[], unspent_authhead boolean)
  LANGUAGE sql STABLE
AS $$
  WITH RECURSIVE walk AS (
    SELECT
        transaction_hash AS migration_hash,
        transaction.internal_id AS migration_internal_id,
        NOT EXISTS (SELECT NULL FROM input
          WHERE output.transaction_hash = input.outpoint_transaction_hash AND
                output.output_index = input.outpoint_index) AS is_unspent,
        false AS exceeds_max_depth,
        0 AS depth
      FROM output
      INNER JOIN transaction ON transaction.hash = transaction_hash
      WHERE transaction_hash = authbase_transaction_hash AND output_index = 0
    UNION ALL
    SELECT transaction.hash,
        transaction.internal_id,
        -- true if the output at transaction.hash, index 0 is unspent
        NOT EXISTS (SELECT NULL
          FROM output INNER JOIN input ON
                output.transaction_hash = input.outpoint_transaction_hash AND
                output.output_index = input.outpoint_index
            WHERE
              output.transaction_hash = transaction.hash AND
              output.output_index = 0
          ) AS is_unspent,
        walk.depth > 100000 AS exceeds_max_depth,
        walk.depth + 1 AS depth
      FROM walk
        INNER JOIN input
          ON walk.migration_hash = input.outpoint_transaction_hash AND input.outpoint_index = 0
        INNER JOIN transaction
          ON input.transaction_internal_id = transaction.internal_id
        WHERE NOT (walk.is_unspent OR walk.exceeds_max_depth)
  ),
  -- one link per depth means the walk never forked
  shape AS (
    SELECT count(*) = max(depth) + 1 AS is_single_path FROM walk
  ),
  single_path AS (
    SELECT array_agg(migration_hash ORDER BY depth) AS authchain_hashes,
        array_agg(migration_internal_id ORDER BY depth) AS authchain_internal_ids,
        (array_agg(is_unspent ORDER BY depth DESC))[1] AS unspent_authhead
      FROM walk
  ),
  -- only scanned when the walk forked: each path carries its own arrays
  forked_paths AS (
    WITH RECURSIVE cte AS (
      SELECT
          transaction_hash AS migration_hash,
          ARRAY[transaction_hash] AS authchain_hashes,
          ARRAY[transaction.internal_id] AS authchain_internal_ids,
          NOT EXISTS (SELECT NULL FROM input
            WHERE output.transaction_hash = input.outpoint_transaction_hash AND
                  output.output_index = input.outpoint_index) AS is_unspent,
          false AS exceeds_max_depth,
          0 AS depth
        FROM output
        INNER JOIN transaction ON transaction.hash = transaction_hash
        WHERE transaction_hash = authbase_transaction_hash AND output_index = 0
      UNION ALL
      SELECT transaction.hash,
          cte.authchain_hashes || transaction.hash,
          cte.authchain_internal_ids || transaction.internal_id,
          NOT EXISTS (SELECT NULL
            FROM output INNER JOIN input ON
                  output.transaction_hash = input.outpoint_transaction_hash AND
                  output.output_index = input.outpoint_index
              WHERE
                output.transaction_hash = transaction.hash AND
                output.output_index = 0
            ) AS is_unspent,
          cte.depth > 100000 AS exceeds_max_depth,
          cte.depth + 1 AS depth
        FROM cte
          INNER JOIN input
            ON cte.migration_hash = input.outpoint_transaction_hash AND input.outpoint_index = 0
          INNER JOIN transaction
            ON input.transaction_internal_id = transaction.internal_id
          WHERE NOT (is_unspent OR exceeds_max_depth)
    ) SELECT authchain_hashes, authchain_internal_ids, is_unspent FROM cte WHERE is_unspent
  )
  SELECT authchain_hashes[array_upper(authchain_hashes, 1)] AS authhead,
      authchain_hashes, authchain_internal_ids, unspent_authhead
    FROM single_path
    WHERE unspent_authhead AND (SELECT is_single_path FROM shape)
  UNION ALL
  SELECT authchain_hashes[array_upper(authchain_hashes, 1)] AS authhead,
      authchain_hashes, authchain_internal_ids, is_unspent AS unspent_authhead
    FROM forked_paths
    WHERE (SELECT NOT is_single_path FROM shape);
$$;
COMMENT ON FUNCTION collect_authchains (bytea) IS 'Recursively scan from the provided hash, aggregating all possible authchains (across network splits) through their latest, unspent authhead. Each row is one unspent authhead; an authhead more than 100,002 links past the authbase is not returned.';
