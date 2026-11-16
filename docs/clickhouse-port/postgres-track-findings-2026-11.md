<!-- cspell:ignore paryon chipnet pkh subquery datacache qlog Prioritised -->

# Postgres and library findings (November 2026) checked against the v2 API

In November 2026 the paryon_library work on Postgres + Hasura (library PRs #279 and #280, `docs/chaingraph.md`
"Filters that cover the whole protocol" on the library branch `chaingraph/user-loan-closures`) produced six findings.
This note checks each one against the ClickHouse-backed v2 API (`src/api/*`, DDL in `src/store/clickhouse/ddl/`) at
`7224908`, and proposes changes where v2 falls short. Docs and analysis only: no code was changed and nothing ran.

Sources:

- v2 code and DDL at `7224908`; design in [phase2-api.md](phase2-api.md) and the fix passes.
- v2 on mainnet: the fix14e session (2026-10-16, `chaingraph-performance/2026-10-16-fix14e-api/`, node 1 =
  `bchn-mainnet`): `runner/results/catalogue-paryon.json` (latency, 9 warm runs over HTTP) and
  `results/qlog-paryon.tsv` (rows read and ClickHouse CPU per document). The catalogue's variables are small users:
  7 loan keys (L2–L5, L29), 5 loan token ids (L22), 1 locking bytecode (L9, L14, L24), 3 sidecar commitments (L10, L16).
- Postgres measurements from the library session (read only, not copied here): `user-history-perf/` (2026-11-16),
  `redemption-history/` (PR #280), `closures-rewrite/` (PR #279), `gke-datacache/results/` and `pc1-cold/`
  (2026-11-11).

## Summary

| # | Finding | v2 status |
|---|---|---|
| 1 | `_or` across relationships should plan as a union | Partly handled |
| 2 | Start from the user's rows; range scans for the three lookups | Partly handled (range scans yes; user first no) |
| 3 | Cold cache: every user query should touch only the user's rows | Partly handled |
| 4 | Grouped aggregates over a bounded key list, with bounded cost | Partly handled |
| 5 | A stable, meaningful order key instead of internal ids | Not handled |
| 6 | A way to ship hand-written UNION / GROUP BY | Partly handled (UNION and GROUP BY exist in the API; no hand-written SQL) |

## 1. `_or` across relationships

**Status: partly handled.**

**Evidence.**

- A `transactions` root first picks a set of candidate transactions from a positive condition that an index can
  answer, then checks the whole filter on those candidates only (`transactionCandidates`, `src/api/sql.ts:2326-2373`).
  When every branch of an `_or` yields a candidate set, the candidates are the `UNION ALL` of the branch sets
  (`sql.ts:2364-2371`). Each branch is then checked again on the candidates only: every `has_output` / `has_input`
  semi-join is limited to `transaction_hash IN (candidates)` (`restrict`, `sql.ts:1843`; the `_or` at
  `sql.ts:2013-2016`). So `where: { _or: [{ has_output: A }, { has_input: { outpoint: A } }] }` already plans as
  "transactions with an output in A, union transactions spending an output in A". That is the shape the library
  had to split into two documents on Postgres (PR #280: `UserRedemptionSidecarCreations` and
  `UserRedemptionSidecarSpends`).
- But the union is the last choice. The order is fixed by the kind of condition, not by its size
  (`sql.ts:2345-2372`): output-side conditions (`hash`, `has_output`, also inside `_and`) first; then a top-level
  `has_input` with an outpoint condition; then the first `_and` part that has candidates; only then the `_or`.
- The v2 catalogue's L10 `UserRedemptionInteractions` (the document PR #280 replaced) has a top-level
  `has_input: { outpoint: { token_category: redeemer } }` next to the user's `_or`. The candidates are therefore every
  spend of the redeemer category on mainnet; the user's `_or` only filters them. In fix14e, for a user with 3 sidecar
  commitments and 8 result rows, L10 read 27.2 M rows and used 3.0 CPU-s (193 ms wall). That cost does not depend on
  the user, the same failure Postgres showed for beta.4 (2.1 s for every user, `redemption-history/pr-body.md`).
  L9 `UserRedemptionSidecarCommitments` has the same shape (0.69 M rows for a user with no rows).
- If one `_or` branch has no index-backed condition, the whole `_or` gives no candidates (`sql.ts:2368`).
- `_or` inside an `OutputFilter` or `InputFilter` (the `outputs` and `inputs` roots, nested relationship filters) is a
  plain `OR` of predicates (`sql.ts:1431-1436`, `sql.ts:1637-1638`); there is no union there.

**Proposal.**

1. Choose the candidate set by size, not by kind. Collect every positive, index-backed source: the output-side sets,
   the `has_input` spend set, each `_and` part, and the union of an `_or` whose branches all have one. Count each
   with a `LIMIT k + 1` probe (the counted check `chainStep` already uses, `sql.ts:2304-2316`) and start from the
   smallest; intersect the others in increasing size, as the existing chain does. With this, L10 would start from
   the user's sidecars (the `_or` union, a few dozen rows) instead of every redeemer spend.
2. Say in the schema description of `TransactionFilter._or` that an `_or` whose branches each have an index-backed
   condition is read as a union of those reads.
3. Add the library's two new redemption documents and the L10 shape for a large user (1,714 transactions) to the
   catalogue, and record rows read next to latency.

## 2. Start from the user's rows; range scans on sorted keys

**Status: partly handled.** The three lookups are range reads on sorted keys. Starting from the user's rows is not a
rule: it happens only when the document puts the user's condition where the planner looks first.

**Evidence: the three lookups.**

| Lookup | Sorted key that serves it | Notes |
|---|---|---|
| Outputs by token category, capability, commitment prefix | `output` projection `p_category`, `ORDER BY (token_category, nonfungible_token_commitment_key)` (`ddl/060_projections.sql:45-49`); spent outputs: `spend` projection `p_category`, same key (`ddl/070_spend.sql:55-59`) | A commitment prefix becomes `startsWith(nonfungible_token_commitment_key, …)`, a range on the second key column ([phase2-api.md](phase2-api.md) §1.3). Capability is not a key column: it filters the rows of the category and commitment range. For Paryon's categories the commitment's first byte already separates the states, so this costs little. |
| Outputs by locking bytecode | `output` projection `p_script`, `ORDER BY locking_bytecode_prefix` (first 25 bytes; `060_projections.sql:39-43`); spent outputs: the `spend` table's own key (`070_spend.sql:48-50`) | P2PKH (25 bytes) is an exact key match; longer scripts read their 25-byte prefix range, then compare the full bytecode. Lists are bound as subquery sets of at most 1,000 values each so the key is used (phase2-api.md §1.3). Hasura on production matched only the first 25 bytes too (PR #279). |
| Spends by outpoint | `input` projection `p_outpoint`, `ORDER BY (outpoint_transaction_hash, outpoint_index)`, granularity 128 (`060_projections.sql:55-60`) | fix14e X5 (`GetSpendingTransactions`): 72 ms, `input.p_outpoint` in the plan. |

**Evidence: user first.**

- Candidate order is by kind and, for several output-side sets, by document order (`sql.ts:2341-2352`;
  [fix-pass-11.md](fix-pass-11.md) §9: "Candidates intersected in document order as a chain"). A later set takes the
  primary key on the earlier sets' hashes only while they hold at most 256 transactions (`chainKeySetMax`,
  `sql.ts:2280`).
- The `outputs` root takes its candidates from the root filter's own columns (`src/api/roots.ts:502-506`). A user
  condition under `transaction:` is checked after that (`sql.ts:1400-1405`).
- Rows read on mainnet (fix14e, `qlog-paryon.tsv`) show both cases:

| Document | Read first | Result rows | Rows read | CPU-s | Wall |
|---|---|---|---|---|---|
| L2 LoanCompletedRedemptions | user (`has_output` on 7 loan keys) | 7 | 0.21 M | 0.09 | 51 ms |
| L3 LoanInterestPayments | user (`has_input` on 7 sidecars) | 56 | 0.42 M | 0.13 | 57 ms |
| L22 LoanClosures | user (`has_input` on 5 sidecars) | 21 | 2.36 M | 0.23 | 108 ms |
| L4 UserLoanInteractions | user, plus a full-range `block_window` | 82 | 3.39 M | 0.35 | 118 ms |
| L24 UserInitiatedLoanClosures | protocol (every loan NFT spend at the loan contract); the user's input 4 is in `_and` | 1 | 1.19 M | 0.17 | 65 ms |
| L10 UserRedemptionInteractions | protocol (every redeemer spend) | 8 | 27.2 M | 3.03 | 193 ms |
| L16 UserStartedAndSwappedRedemptions | protocol (every redeemer mutable output); the user's sidecar is under `transaction:` | 4 | 55.3 M | 3.51 | 196 ms |

  L24 is cheap only because mainnet's loan contract spends are still few; it grows with the protocol, as it did on
  Postgres (PR #279: 1.25 M buffers for every user before the change, 1–39 k after). No trace of L16 was captured, so
  which of its reads makes up the 55 M rows is not known; it does not depend on the user's sidecars.

**Proposal.**

1. The size-based choice of finding 1 (proposal 1) also fixes L24: the user's spends at input 4 (`spend` by script)
   are far fewer than the loan contract's.
2. Give the `outputs` and `inputs` roots the same choice: when the filter's `transaction:` part has candidate
   transactions that are fewer than the root's own matches, read the outputs of those transactions by primary key
   (`output` is sorted by `transaction_hash`), then apply the root's own conditions. That fixes L16.
3. No DDL change is needed for the three lookups. Adding capability to the `p_category` key is not worth a rebuild of
   the projection for Paryon's documents.

## 3. Cold cache: every user query should touch only the user's rows

**Status: partly handled.**

**Evidence.**

- v2 does not do serial point reads per row. Each root field is one statement; each nested relationship reads all its
  parents' keys in one subquery ([phase2-api.md](phase2-api.md) §1.1, `src/api/compile.ts`). ClickHouse reads
  granules of 128 rows (`output`, `p_outpoint`) or 1,024 rows (other tables and projections), so a cold read costs a
  few granule reads per key range, not one page per row.
- Postgres, cold (gke-datacache `A-cold.log`, 2026-11-11): the redeemer's `getHistoricalLoansForUser` took 68.7 s,
  of which `UserInitiatedLoanClosures` 38.3 s and `LoanClosures` 30.4 s.
- v2, cold, fix14e (first request, ms): L3 891 (warm 63), L12 89, L30 2,088, L31 1,468, L33 3,281, L35 4,980, X6 2,217.
  A ClickHouse restart with the page cache kept: L3 785, L35 4,183.
- Not covered: the documents that start from protocol-wide rows (L10, L16, L24, finding 2) cost the same cold for
  every user. Each data part a statement touches also has a fixed cost (key analysis, one read task per part;
  [fix-pass-13.md](fix-pass-13.md) §1), and a cold cache adds disk reads to each.
- v2 has never been measured with a large user (the library's redeemer has 330 loan keys; the catalogue uses 7)
  or cold on the user documents L2, L4, L10, L22, L24.

**Proposal.**

1. Fix the start point first (findings 1 and 2).
2. In the next mainnet session, run the user documents with the library's sample users (`user-history-perf/
   samples.json`: 330, 44, 10 and 2 loan keys, plus the 1,714-transaction redemption user), warm and cold. Record
   rows read against the user's own row count. The expected result is rows read growing with the user's rows and
   not with the protocol's.

## 4. Grouped aggregates over a bounded key list

**Status: partly handled.** Group-by exists and can be limited to a key list. It cannot sum a related row's value
per key, and its cost is bounded by time and admission, not by the key list.

**Evidence.**

- Group-by roots: `output_groups`, `spend_groups`, `transaction_groups`, `block_groups`, `unspent_output_groups`
  (`docs/clickhouse-port/v2-schema.graphql:686-858`; keys and summed fields in `src/api/aggregates.ts:36-175`).
  Spend keys: the spent output's locking bytecode, commitment, token category, and the spending transaction's hash.
- The number of interest payments per loan, for N loan ids, fits in one request:
  `spend_groups(group_by: [OUTPOINT_TOKEN_CATEGORY], where: { outpoint: { token_category: { _in: $loanIds },
  nonfungible_token_capability: { _eq: NONE } }, transaction: { has_input: { outpoint: { token_category: { _eq:
  $paryonTokenId }, nonfungible_token_commitment: { _eq: "07" } } } } })`. The rows come from `spend.p_category` for
  the listed categories only.
- The interest amount per loan does not. The library's variant (`user-history-perf/variants/
  *.InterestAggregate_perLoan.request.json`) sums input 1's value and output 1's value of each interest transaction,
  grouped by the category of input 2. A v2 group can only sum fields of the rows it groups, and its key must be a
  column of those rows (`aggregates.ts`, `AggregateSpec`).
- Limits: at most 1,000 groups per page (`maxLimits.groups`, `src/api/roots.ts:69-77`); a 30 s server-side budget for
  every aggregate and group-by statement (`src/api/db.ts:75-95`, `CHAINGRAPH_API_AGGREGATE_TIMEOUT_MS`,
  `src/api/main.ts:22-26`); admission control predicts each request's CPU from past requests of the same shape and
  refuses with `OVERLOADED` when the budget is spent (`src/api/admission.ts:1-50`). None of these ties the cost to
  the key list: a `spend_groups` with no `where` over all of mainnet is accepted and runs for up to 30 s.
- No catalogue document uses a group-by root for Paryon data (only X11, X14–X16 use aggregates), so none has been
  measured on mainnet.
- The large responses the library sees (`user-history-perf` summary: `UserRedemptionSidecarCreations` 4.0 MB,
  `UserRedemptionSidecarSpends` 3.1 MB, `LoanBorrowingTxs` 1.4 MB, `UserLoanInteractions` 1.3 MB) are history lists
  with every input and output selected. Where the app needs only totals, a group-by answers in a few hundred bytes.

**Proposal.**

1. **Sums over a transaction's own inputs and outputs, grouped by one of its inputs.** Extend `transaction_groups`
   with a group key "token category of the output spent by input i" and summed fields "value of input i" and "value
   of output j", for example:
   `transaction_groups(group_by: [{ input_outpoint_token_category: { input_index: 2 } }], where: …) { key {
   input_outpoint_token_category } count sum { input_value_satoshis(input_index: 1) output_value_satoshis(output_index:
   1) } }`. The statement reads the matching spends by `spend.p_category` (the key list), then those transactions'
   input 1 and output 1 by primary key.
2. **Bound the cost by the key list.** When a group-by's key column is restricted by an `_eq` / `_in` list on an
   index-backed column (category, locking bytecode), read only those key ranges, and let admission price the request
   by the list length. Refuse a group-by over mainnet-sized sets without such a list unless the caller is a trusted
   document; the stats and dashboard needs that cover the whole protocol can stay as trusted documents.
3. Add the per-loan interest count and sum, for 2, 44 and 330 loan ids, to the catalogue.

## 5. A stable, meaningful order key

**Status: not handled.** v2 orders and pages by internal ids, exposes them, and allocates them per instance in
commit order.

**Evidence.**

- `transactions` orders by `internal_id` by default, and `after` / `before` are internal ids (`src/api/roots.ts:360-371`;
  schema: "keyset on internal_id"). `outputs` and `inputs` order by `(transaction_internal_id, output_index /
  input_index)` (`roots.ts:479-482`, `roots.ts:560-563`). An `order_by` page's cursor is the base64 JSON of that row's
  order values (`src/api/compile.ts:1438-1445`), so it holds internal ids whenever the order does.
- Internal ids are fields of the schema: `Transaction.internal_id`, `transaction_internal_id`, `block_internal_id`
  (`v2-schema.graphql:67, 201, 251, 332, 420`), and filterable (`internal_id: BigIntComparison`).
- Ids are allocated in commit order per writer, reserved in ranges of 100,000 (`src/store/clickhouse/id-allocator.ts:1-45`),
  and differ between instances. The agent starts a save for every parsed block without waiting for the previous one
  (`src/agent.ts:1887`), and the ClickHouse store's limit on concurrent saves is off by default
  (`CHAINGRAPH_CLICKHOUSE_MAX_IN_FLIGHT_SAVES` = 0, `src/config.ts:524-536`). A from-scratch sync can therefore give
  ids out of chain order, as the library saw on Postgres (113 of 1,714 rows up to 49 blocks out of order). This was
  not measured on the ClickHouse store.
- The catalogue already shows the effect: L3, L4 and L24 compare to v1 only as "equal-unordered (v2 rows ascending
  by v2 internal ids)".
- There is no way to order by chain position: `TransactionOrderBy` has `hash`, `input_count`, `internal_id`,
  `locktime`, `output_count`, `output_value_satoshis`, `size_bytes`, `version` (`v2-schema.graphql:1361-1370`). Block
  height and `transaction_index` exist only on `block_inclusions`.
- Some v2 speed-ups rely on id order: the candidate window reads candidates in internal-id order, using the
  `transaction_internal_id` stored on `output` and `spend` rows ([fix-pass-6.md](fix-pass-6.md) §5), and unfiltered
  pages use the `p_node_tx` projection sorted by `(node_internal_id, transaction_internal_id)`.

**Proposal.**

1. **Chain position, per node.** Define a transaction's position for a node as (height of the block the node accepts
   it in, its `transaction_index` in that block); transactions in the node's mempool come after every block, ordered
   by transaction hash. The same chain gives the same positions on every instance.
2. **Order and cursor.** Add `order: CHAIN` (ascending or descending) to `transactions`, and an equivalent to
   `outputs` and `inputs` (then by `output_index` / `input_index`). The cursor is an opaque encoding of (height,
   transaction_index, hash). A page after a blue/green switch continues correctly without the library's instance
   check. A re-org below the cursor still moves rows; the response can return the tip hash the page was read at so
   the client can detect it.
3. **Store.** `tx_acceptance` already holds `height` per node, 0 in the mempool (`ddl/020_acceptance.sql:54-70`), with
   the projection `p_node_height` on `(node_internal_id, height)` (`060_projections.sql:82-85`). Add
   `transaction_index` to `tx_acceptance` (written with the block's acceptance rows) and extend the projection's key
   to `(node_internal_id, height, transaction_index)`. The candidate window then reads candidate positions from the
   acceptance rows it already reads. Measure the cost against the id-order window on L33 and L35 before making
   chain order the default.
4. **Ids.** Keep the internal id fields for diagnostics, and say in their schema descriptions that they are
   per-instance and not in chain order. Once chain order exists, make it the default order of the paged roots.

## 6. Hand-written UNION / GROUP BY

**Status: partly handled.** v2 has no raw SQL entry point, by design: every request goes through the compiler, which
adds the snapshot, per-node acceptance, row caps and admission. The two needs behind the finding are partly covered:
UNION through `_or` (finding 1) and GROUP BY through the `*_groups` roots (finding 4).

**Evidence.** Hasura Native Queries and tracked SQL functions have no counterpart in v2. Trusted documents
(`src/api/plugins.ts:139-185`) are stored GraphQL documents, not SQL. Special shapes are added as named roots written
in TypeScript, for example `unspent_output_groups` and `outputs_by_transaction_hash`.

**Proposal.** Do not add raw SQL. Make the union choice by size (finding 1) and add the grouped sums (finding 4). If a
statement still cannot be expressed, add it as a named root in TypeScript, with its own spec and a catalogue entry,
so it keeps the snapshot, acceptance and admission rules.

## Prioritised v2 changes

1. **Choose candidates by size across all index-backed conditions**, including `_or` unions and `_and` parts, and
   give the `outputs` / `inputs` roots the same choice through their `transaction:` filter (findings 1, 2, 3).
   Expected: L10 from 27 M rows to the user's sidecar transactions; L16 and L24 likewise.
2. **Measure user documents at real user sizes**, warm and cold, with the library's sample users and its new document
   shapes (PRs #279, #280), recording rows read against the user's row count (findings 2, 3).
3. **Chain position order and cursor** (height, transaction_index, mempool last), with `transaction_index` added to
   `tx_acceptance` (finding 5).
4. **Grouped sums over a transaction's inputs and outputs, priced by the key list** (findings 4, 6).
5. **Schema descriptions:** `_or` is read as a union when every branch is index-backed; internal ids are per-instance
   and not chain order (findings 1, 5).
