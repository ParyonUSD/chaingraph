CREATE OR REPLACE FUNCTION collect_authchains (authbase_transaction_hash bytea)
  RETURNS TABLE(authhead bytea, authchain_hashes bytea[], authchain_internal_ids bigint[], unspent_authhead boolean)
  LANGUAGE sql STABLE
AS $$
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
        -- true if the output at transaction.hash, index 0 is unspent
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
  ) SELECT authchain_hashes[array_upper(authchain_hashes, 1)] as authhead_transaction_hash, authchain_hashes, authchain_internal_ids, is_unspent as unspent_authhead from cte WHERE is_unspent;
$$;
COMMENT ON FUNCTION collect_authchains (bytea) IS 'Recursively scan from the provided hash, aggregating all possible authchains (across network splits) through their latest, unspent authhead. If the maximum depth of 100,000 is exceeded, the 100,000th authhead will be returned, and unspent_authhead will be set to false.';
