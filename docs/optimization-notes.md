# Optimization notes

Measured performance work on the pipeline: what was slow, why (read from the query plan and the
Spark UI), what was changed, and the numbers before and after. Every entry states the data and
the machine it was measured on; numbers from different setups are not compared.

Two parts, because the two environments expose different things:
- **Local (Spark internals):** Spark UI, stage and task metrics, join strategies, AQE, skew.
  How to keep the UI open or replay a run: `docs/spark-ui.md`.
- **Databricks (platform):** serverless compute has no Spark UI; it is measured with the query
  profile, and tuned with join hints, partitioning and Delta file layout. Not started yet.

## Setup used for local measurements

| | |
|---|---|
| Machine | GitHub Codespaces, 2 cores, 8 GB RAM |
| Spark | PySpark 4.2, local mode (`local[*]`), driver memory 4 GB (`netusage.session.local_spark`) |
| Shuffle partitions | 16 (`spark.sql.shuffle.partitions`; Spark's default of 200 is sized for clusters) |
| AQE | on (Spark default): coalesces small shuffle partitions, may change join strategies at run time |
| Data | SMALL profile: 1M traffic events over 2025, 12,000 rules, 50,000 AD groups (`config.py`) |

How the numbers are read: the Spark UI while the session is open (port 4040), or its REST API
(`/api/v1/applications/<app-id>/stages/<id>/0/taskList`, `/sql?details=true`) for exact task and
plan-node metrics.

---

## Local

### 1. Matching: the range join between events and rules

`match_rules` (`src/netusage/transforms/matching.py`) finds, for every traffic event, every rule
whose resolved IP range, port range and resolution period contain it, with the same protocol.
Only one of these conditions is an equality: the protocol. The rest are ranges (`between`, `>=`,
`<`).

#### Before: the naive join (equality on protocol only)

**Plan.** `SortMergeJoin [protocol], [rule_protocol]` with the IP, port and period conditions
as a post-join condition, checked pair by pair. Both sides are shuffled by protocol; AQE then
coalesces the 16 shuffle partitions to **2** (TCP and UDP). Every other join in the query is a
broadcast hash join against a small lookup table.

**Measured** (full details: `docs/exercises/matching-step2-naive.md`):

| | One month (Jan 2025) | Full year (2025) |
|---|---|---|
| Events entering the join (TCP / UDP) | 70,884 / 6,949 | ~863k / ~84k |
| `rule_access` rows entering the join (TCP / UDP) | 346,467 / 41,525 | 346,467 / 41,525 |
| Comparisons (events × rules, same protocol) | ~2.5 × 10¹⁰ | ~3.0 × 10¹¹ |
| Candidate pairs → matches | 88,374 → 79,486 | not reached |
| Query time | **585.6 s (9.8 min)** | **did not finish** (killed after ~60 min; ~1 h 45 min estimated) |
| Join stage: TCP task / UDP task | 551 s / 20.5 s | 55+ min (running) / finished |
| Cost per comparison | ~22 ns | |
| Spill, GC | none, 0.2 s | GC 2.4 s in an hour |

**Why it is slow.**
- **Comparisons, not data volume.** About 10 MB of shuffled input per month became 2.5 × 10¹⁰
  comparisons. Only one pair in ~280,000 produces a candidate: an event is compared with every
  rule of its protocol, although only rules whose range includes its IP can match.
- **Skew from a 2-value key.** A join keyed on protocol has at most 2 busy tasks, and the
  protocols are unequal (~90% TCP): the TCP task does ~99% of the work and the second core is
  idle for almost the whole join. On a cluster, all but one core would be.
- **Time is not used.** Every resolution state of the year is compared with every event, even
  states that cannot be valid at the event's time; the period condition only rejects them after
  the comparison.
- **Not the cause:** memory (no spill, little GC), the membership semi-join (removes only ~10%
  of the candidates), the rest of the query (~15 s of 585 s).

#### After: binned join

**Not built yet** (Step 3). Plan: derive the IP's /24 block (`ip >> 8`) on both sides, explode
each rule range into the blocks it covers, join on `(protocol, block)`, then apply the same
range condition (`grants_event()`). Expected: far fewer comparisons and thousands of join keys
instead of 2. To be measured on the same data, one month and full year, against the numbers
above; the binned output must equal the naive output.

### Other observations

- **`latest_snapshot` costs nothing at scan time on Delta.** Its "one-row max `batch_date`" side
  appears as a `LocalTableScan` in the plan: Delta answers the `max` from its transaction log
  statistics, so no Parquet file is read for it.
- **Flag-then-filter is free.** Silver flags rows with left joins (`is_unknown_user`,
  `is_orphan`, `has_resolution`); matching then filters on those flags. The optimizer turns each
  *left join + filter on the match* into an inner join, so flagging adds no extra cost here.
- **Large broadcast to watch.** The membership semi-join broadcasts all memberships
  (1,986,735 rows, 320 MiB as reported by the UI at SMALL). At FULL scale that would be several
  GB. Parked in `docs/later.md`.

---

## Databricks

Not measured yet. Known constraints of serverless compute (checked when the workspace was set up):
shuffle partitions can be set; `cache()` is accepted but cannot be verified; the broadcast
threshold and the AQE switch cannot be changed (AQE is always on); there is no Spark UI and no
`sparkContext` (query profile only). So join strategies there are steered with hints
(`F.broadcast()`, Databricks' range-join hint) and data layout, not with session settings.
