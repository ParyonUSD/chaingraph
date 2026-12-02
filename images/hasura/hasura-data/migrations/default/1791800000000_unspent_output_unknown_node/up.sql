-- (Re)create unspent_output(node_name) for the registered nodes. The
-- agent calls it whenever tracking is configured (once all nodes are
-- registered) and when it creates the per-node indexes. Serialised by a
-- transaction-scoped advisory lock (idempotent: the last build wins and every
-- build reads the current node table). Per node (the node id a literal, so `<id> = ANY (unspent_node_ids)`
-- matches that node's partial indexes; the other nodes' arms are removed at
-- plan time by `node_name = '<name>'`):
--   (a1) stored token outputs with a locking bytecode up to 1,000 bytes:
--        index-only through the covering per-node category index;
--   (a2) every other stored output (no token, or a longer locking bytecode):
--        the per-node "other" index, keyed on the category too, so a category
--        filter is an index condition there (no token: NULL keys, deduplicated);
--   both also reachable through the per-node 25-byte prefix index; each row
--   re-checked live when spent above the watermark or by a dirty
--   transaction, or created by a dirty transaction. The two arm predicates
--   are complementary and spelled exactly as the index predicates, so the
--   planner matches them.
-- Shared arms (node resolved once):
--   (b1) unprocessed outputs of transactions above the minimum input watermark;
--   (d1) outputs spent by released transactions the node no longer accepts;
--   (d2) outputs of transactions the node started accepting;
--   (f)  the live per-node test, instead of every other arm, when the read
--        mode is "live" or the node is not served from the stored set yet
--        (unspent_tracking_serves_node: its per-node indexes are not valid,
--        or the events recorded before they were are not consumed). Every
--        arm is gated by that one per-query value, so the arms never overlap.
-- An unknown name returns no rows without reading any output: the other arms
-- require a served node, and (f) requires the name to exist, checked once per
-- query.
CREATE OR REPLACE FUNCTION unspent_tracking_build_root ()
  RETURNS void LANGUAGE plpgsql AS $build$
DECLARE
  arms text := '';
  node record;
  live_test_literal text;
  live_test constant text := $f$CASE
      WHEN EXISTS (
        SELECT 1 FROM input i
        WHERE i.outpoint_transaction_hash = o.transaction_hash AND i.outpoint_index = o.output_index
          AND (EXISTS (SELECT 1 FROM block_transaction bt
                       JOIN node_block nb ON nb.block_internal_id = bt.block_internal_id
                       WHERE bt.transaction_internal_id = i.transaction_internal_id
                         AND nb.node_internal_id = (SELECT n.internal_id FROM node n WHERE n.name = node_name))
            OR EXISTS (SELECT 1 FROM node_transaction nt
                       WHERE nt.transaction_internal_id = i.transaction_internal_id
                         AND nt.node_internal_id = (SELECT n.internal_id FROM node n WHERE n.name = node_name))))
      THEN false
      ELSE EXISTS (
        SELECT 1 FROM transaction t
        WHERE t.hash = o.transaction_hash
          AND (EXISTS (SELECT 1 FROM block_transaction bt
                       JOIN node_block nb ON nb.block_internal_id = bt.block_internal_id
                       WHERE bt.transaction_internal_id = t.internal_id
                         AND nb.node_internal_id = (SELECT n.internal_id FROM node n WHERE n.name = node_name))
            OR EXISTS (SELECT 1 FROM node_transaction nt
                       WHERE nt.transaction_internal_id = t.internal_id
                         AND nt.node_internal_id = (SELECT n.internal_id FROM node n WHERE n.name = node_name))))
    END$f$;
  stored_arm constant text := $t$  SELECT o.* FROM output o
  WHERE node_name = %1$L AND %2$s = ANY (o.unspent_node_ids) AND %3$s
    AND (SELECT unspent_tracking_serves_node(node_name))
    AND CASE
      WHEN CASE WHEN (SELECT unspent_tracking_read_mode()) = 'hash'
             THEN (o.transaction_hash, o.output_index) IN (
                    SELECT r.outpoint_transaction_hash, r.outpoint_index FROM unspent_tracking_recent_spends() r)
             ELSE EXISTS (
                    SELECT 1 FROM input i
                    WHERE i.outpoint_transaction_hash = o.transaction_hash AND i.outpoint_index = o.output_index
                      AND (i.transaction_internal_id > (SELECT min(p.input_transaction_internal_id) FROM unspent_tracking_progress p)
                        OR i.transaction_internal_id IN (SELECT d.id FROM unspent_tracking_dirty_transactions() d)))
           END
        OR o.transaction_hash IN (SELECT c.hash FROM unspent_tracking_dirty_creators() c)
      THEN %4$s
      ELSE true
    END
  UNION ALL
$t$;
BEGIN
  -- one build at a time (two agents, or one agent configuring per node, or the
  -- migration): concurrent CREATE OR REPLACE of the same function fails with
  -- "tuple concurrently updated"; the lock is held until the caller commits
  PERFORM pg_advisory_xact_lock(1970172787);
  -- stored arms only for nodes whose per-node indexes are valid (the others
  -- are answered by the live per-node test; unspent_tracking_serves_node gates every arm at run time)
  FOR node IN SELECT n.internal_id, n.name FROM node n
                JOIN unspent_tracking_nodes r ON r.node_internal_id = n.internal_id
                ORDER BY n.internal_id LOOP
    live_test_literal := replace(live_test, '(SELECT n.internal_id FROM node n WHERE n.name = node_name)', node.internal_id::text);
    arms := arms
      || format(stored_arm, node.name, node.internal_id,
           'o.token_category IS NOT NULL AND octet_length(o.locking_bytecode) <= 1000', live_test_literal)
      || format(stored_arm, node.name, node.internal_id,
           '(o.token_category IS NULL OR octet_length(o.locking_bytecode) > 1000)', live_test_literal);
  END LOOP;
  EXECUTE 'CREATE OR REPLACE FUNCTION unspent_output (node_name text) RETURNS SETOF output LANGUAGE sql STABLE AS $root$'
    || chr(10) || arms
    || format($shared$  SELECT o.* FROM unspent_tracking_backlog_transactions() b
  CROSS JOIN LATERAL (
    SELECT * FROM output WHERE output.transaction_hash = b.hash OFFSET 0) o
  WHERE o.unspent_node_ids IS NULL
    AND (SELECT unspent_tracking_serves_node(node_name))
    AND %1$s
  UNION ALL
  SELECT o.* FROM unspent_tracking_released_spends((SELECT n.internal_id FROM node n WHERE n.name = node_name)) r
  CROSS JOIN LATERAL (
    SELECT * FROM output
      WHERE output.transaction_hash = r.outpoint_transaction_hash AND output.output_index = r.outpoint_index OFFSET 0) o
  WHERE NOT ((SELECT n.internal_id FROM node n WHERE n.name = node_name)::integer = ANY (o.unspent_node_ids))
    AND (SELECT unspent_tracking_serves_node(node_name))
    AND %1$s
  UNION ALL
  SELECT o.* FROM unspent_tracking_gained_creators((SELECT n.internal_id FROM node n WHERE n.name = node_name)) c
  CROSS JOIN LATERAL (
    SELECT * FROM output WHERE output.transaction_hash = c.hash OFFSET 0) o
  WHERE NOT ((SELECT n.internal_id FROM node n WHERE n.name = node_name)::integer = ANY (o.unspent_node_ids))
    AND NOT ((o.transaction_hash, o.output_index) IN (
      SELECT r.outpoint_transaction_hash, r.outpoint_index
        FROM unspent_tracking_released_spends((SELECT n.internal_id FROM node n WHERE n.name = node_name)) r))
    AND (SELECT unspent_tracking_serves_node(node_name))
    AND %1$s
  UNION ALL
  SELECT o.* FROM output o
  WHERE NOT (SELECT unspent_tracking_serves_node(node_name))
    AND (SELECT EXISTS (SELECT 1 FROM node n WHERE n.name = node_name))
    AND %1$s
$shared$, live_test) || '$root$';
  EXECUTE $c$COMMENT ON FUNCTION unspent_output (text) IS 'The outputs unspent according to the named node: created by a transaction the node accepts (in a block it accepts or in its mempool) and not spent by any transaction the node accepts. Served from a per-node set (output.unspent_node_ids) with a live correction for anything the tracking job has not processed yet. Filter by token_category (and nonfungible_token_capability) or use a 25-byte locking bytecode prefix; a call filtered only by locking_bytecode scans every output.'$c$;
END;
$build$;
SELECT unspent_tracking_build_root();
