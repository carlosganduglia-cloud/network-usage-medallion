# Matching, Step 3: binning the range join (design note)

Read before building the binned version of `match_rules`. It explains the idea, why it gives
exactly the same rows as the naive join, the bucket-size trade-off (with numbers measured on
our data), and the choices to make before writing code.

Background: `docs/exercises/matching-step2-naive.md` (the naive run and its numbers) and
`docs/exercises/matching-sql-explore.md` (the same rows, explored in SQL).

---

## 1. The problem, in one line

The naive join's only equality is `protocol == rule_protocol` (`grants_event()`, line 1 of its
condition), so Spark pairs **every event with every rule row of its protocol** and checks the IP,
port and period ranges pair by pair: for January, 70,884 TCP events × 346,467 TCP rule rows ≈
2.5 × 10¹⁰ pairs, ~22 ns each, ~10 minutes, and one useful pair per ~280,000.

The range checks are not the problem; the **number of pairs** is. Spark can only narrow pairs
with equalities (it hashes or sorts on them), never with ranges. So: **add an equality that only
holds for pairs that could match.**

## 2. The idea: a bucket both sides can agree on

Cut the IP space into fixed blocks ("buckets") and give every row the bucket(s) it touches:

```
bucket(ip) = ip >> BITS          # drop the last BITS bits; BITS = 8 gives /24 blocks of 256 IPs
```

- **Event side:** one IP, so exactly **one bucket**: `destination_ip >> 8`.
  `10.0.3.7` → bucket of `10.0.3.0/24`.
- **Rule side:** a range `[ip_start, ip_end]` touches every bucket from `ip_start >> 8` to
  `ip_end >> 8`. One row per bucket it touches: the **explode**.

  ```
  ip_start = 10.0.3.0, ip_end = 10.0.3.255   →  buckets [10.0.3]            1 row
  ip_start = 10.0.3.0, ip_end = 10.0.4.255   →  buckets [10.0.3, 10.0.4]    2 rows
  ip_start = 10.0.0.0, ip_end = 10.0.255.255 →  256 buckets                 256 rows
  ```

Then the join gets a second equality:

```
protocol == rule_protocol  AND  ip_bucket == rule_ip_bucket   ← join keys: hashed / sorted
AND  grants_event() ranges, exactly as today                   ← still checked pair by pair
```

An event to `10.0.3.7` is now paired only with rule rows whose range touches `10.0.3.0/24`,
instead of all 346,467.

In PySpark the explode is two built-in functions, no Python loop:

```python
F.explode(F.sequence(F.shiftright("ip_start", bits), F.shiftright("ip_end", bits)))
```

`sequence(a, b)` builds the array `[a, a+1, ..., b]`; `explode` turns each array element into a
row (the other columns are copied).

## 3. Why the result is exactly the same as the naive join

Two directions, both needed:

1. **No match is lost.** If `ip_start <= ip <= ip_end`, then
   `ip_start >> 8 <= ip >> 8 <= ip_end >> 8` (shifting right keeps the order). So the event's
   bucket is always one of the buckets the rule range was exploded into: every pair the naive
   join would accept still meets in the same bucket.
2. **No false match is added.** The bucket equality only narrows the candidates; the full
   `grants_event()` condition is still applied. A rule row in the same /24 but with a range
   that does not contain the IP is still rejected.

And **no new duplicates:** an event has one bucket and an exploded rule row has distinct
buckets, so one rule row meets one event at most once. The existing dedup on
`(event_id, rule_sys_id)` stays as it is (it removes the multi-range-state duplicates, as today).

How we prove it in tests:
- Run the existing unit tests against **both** versions (parametrize over the strategy).
- New hand-built cases for the bucket edges: IP at `.0` and `.255` of a block, a range that
  spans **two** buckets (the generator never makes one today, see §4), an event in the second
  bucket of that range.
- On TINY generated data: `naive.exceptAll(binned)` and `binned.exceptAll(naive)` both empty
  (the same check as the silver rebuild test).

## 4. Bucket size: the trade-off, measured

Smaller buckets = fewer rule rows per bucket (fewer comparisons) but wide ranges explode into
more rows. Bigger buckets = less explode but more comparisons. Measured on SMALL, January
(usable events before the user lookup, so slight upper bounds):

| `BITS` | Bucket | Rule rows after explode | Comparisons | Largest single bucket (comparisons) |
|---|---|---|---|---|
| naive | none | 387,992 | ~2.5 × 10¹⁰ | ~2.5 × 10¹⁰ (all of TCP) |
| 16 | /16 (65,536 IPs) | 387,992 (×1.0) | 2.0 × 10¹⁰ | 2.0 × 10¹⁰ |
| 12 | /20 (4,096 IPs) | 387,992 (×1.0) | 1.4 × 10⁹ | 1.7 × 10⁸ |
| **8** | **/24 (256 IPs)** | **387,992 (×1.0)** | **9.5 × 10⁷** | **5.2 × 10⁶** |
| 4 | /28 (16 IPs) | 637,841 (×1.6) | 7.3 × 10⁶ | 4.5 × 10⁵ |

Reading it:
- **/16 barely helps:** almost every generated IP is in `10.128.x.x`, so one /16 bucket holds
  nearly everything. A bucket only helps if it splits the data.
- **/24 removes ~99.6% of the comparisons** (2.5 × 10¹⁰ → 9.5 × 10⁷) with **no explode** at
  all: the widest range in the data is 256 addresses and subnets are aligned /24, /26 or /28
  (`SUBNET_PREFIX_LENGTHS` in `config.py`), so every range sits inside one /24 block. At
  ~22 ns per comparison that is about 2 s of comparison work instead of ~9 minutes.
- **/28 is 13× fewer comparisons again**, but the /24 and /26 subnets now explode (×1.6 rows).
  Both are tiny next to the naive join; the remaining cost will be the shuffle and the rest of
  the query, not comparisons.
- **The trade-off only shows with wider ranges.** With /24 buckets and today's data, explode is
  a no-op. Widening the generator's subnets (e.g. allowing /16) is the experiment that makes it
  visible, planned for Session 8.

Recompute these numbers on any data (the funnel views from `matching-sql-explore.md` §2):

```python
bits = 8
q(f"""
WITH e AS (SELECT protocol, shiftright(destination_ip, {bits}) AS b, count(*) AS n
           FROM usable_events GROUP BY 1, 2),
     r AS (SELECT protocol, b, count(*) AS n
           FROM (SELECT protocol,
                        explode(sequence(shiftright(ip_start, {bits}), shiftright(ip_end, {bits}))) AS b
                 FROM usable_access)
           GROUP BY 1, 2)
SELECT sum(e.n * r.n) AS comparisons, max(e.n * r.n) AS biggest_bucket
FROM e JOIN r USING (protocol, b)""")
```

## 5. What binning does not fix

- **Uneven buckets (skew).** The busiest TCP block, `10.128.135.0/24`, holds 6,489 rule rows,
  47× the average of 137. Its task will be the slowest. Things to watch in the Spark UI:
  task max vs median in the join stage, and whether AQE's skew-join handling
  (`spark.sql.adaptive.skewJoin.enabled`, on by default) splits that partition.
- **Time.** Every resolution state of the year is still compared with every event in the same
  bucket, even states that cannot be valid at the event's time. Binning by day as well is
  possible but not needed now (comparisons are already tiny); park it if it ever matters.
- **Very wide ranges.** `sequence` over a huge range (a /8 is 65,536 buckets of /24; `0.0.0.0/0`
  is 16.7M) makes a huge array per row. Not possible with today's data (max 256 addresses);
  if wider ranges are ever generated, cap them or send them through the naive join separately.

## 6. Decisions to make before writing code

1. **Bucket size.** Recommended: `/24` (`BITS = 8`), as a tunable in `config.py`
   (e.g. `MATCH_IP_BUCKET_BITS = 8`), since every tunable number lives there. Simplest to reason
   about (one bucket per range today) and already ~260× fewer comparisons. `/28` is the
   measured alternative.
2. **How the two versions live in the code.** Steps 1, 2, 4 and 5 of `match_rules` are the same
   for both; only step 3 (the range join) differs. Options:
   - a) one `match_rules(..., strategy="binned" | "naive")`, with two private range-join
     functions. One entry point; tests parametrize over `strategy`. **Recommended.**
   - b) two public functions, `match_rules_naive` and `match_rules_binned`, sharing private
     helpers for the other steps.
3. **Default strategy.** Recommended: `binned` for the pipeline; `naive` kept as the reference
   for tests and the before/after numbers in `docs/optimization-notes.md`.
4. **Where the bucket columns are computed.** Recommended: inside the matching module (private
   helpers), not in silver. Buckets are a join technique, not a data fact, and silver
   `rule_access` stays independent of the bucket size.

## 7. Plan for Step 3

1. Branch `matching-binned` from the updated `main`.
2. Add the config value and the private bucket helpers; unit tests for the helpers (event
   bucket, explode of 1-bucket and 2-bucket ranges, `.0`/`.255` edges).
3. The binned range join; parametrize the existing matching tests over both strategies; add the
   two-bucket cases.
4. TINY integration test: naive and binned give identical rows.
5. Run on SMALL, one month and full year, with the Spark UI open; record the "after" numbers in
   `docs/optimization-notes.md` next to the naive ones (same data, same machine).

---

## 8. Measure it: binned on SMALL, one month and full year

Same data, same machine and same Python session as the naive run
(`docs/exercises/matching-step2-naive.md`), so the numbers can go side by side in
`docs/optimization-notes.md`. **Run on Linux** (Codespaces or WSL).

### Expected (estimated before the run)

At ~22 ns per comparison (measured on the naive run), the comparisons themselves take about
2 s for one month (~9.5 × 10⁷) and roughly 25 s for the full year (~12× the events). The rest
of the query (silver, lookups, shuffles, dedup) took ~15 s in the naive one-month run, so:
**one month ~20–60 s, full year ~1–3 min.** An estimate: the shuffle by `(bucket, protocol)` and
the explode are new costs that were not measured yet.

### Data

```bash
ls data/bronze/   # the 8 bronze tables must exist
```

Check which days bronze holds (in the session below): `read("traffic_logs").selectExpr("min(batch_date)",
"max(batch_date)", "count(*)").show()`. January: 2025-01-01 to 2025-01-31, 85,062 rows.

```bash
# Only if data/landing is not SMALL (12,000 rules): regenerate it (~1 min)
uv run python -m netusage.generator --profile small

# One month (A)
rm -rf data/bronze
uv run python -m netusage.jobs.bronze --start 2025-01-01 --end 2025-01-31

# Full year (B), after A
rm -rf data/bronze
uv run python -m netusage.jobs.bronze --start 2025-01-01 --end 2026-01-03
```

### Run

```bash
uv run python
```

```python
import time
from netusage import config as C, io
from netusage.session import local_spark
from netusage.transforms import silver as S
from netusage.transforms.matching import match_rules

spark = local_spark("step3-binned")
sc = spark.sparkContext
print(sc.uiWebUrl)  # Ports tab -> 4040 -> globe icon

read = lambda name: io.read_delta(spark, io.table_target(C.LOCAL_BRONZE_PATH, name))
all_users = S.latest_snapshot(read("users"))
groups = S.ad_groups(read("ad_group"))
access = S.rule_access(
    S.vpn_rules(read("vpn_rules")), S.resolution_states(read("resource_resolution"))
)
events = S.traffic_events(read("traffic_logs"), all_users)
members = S.group_members(read("ad_group_membership"), groups, all_users)

m = match_rules(events, access, members, S.users(read("users")), groups, strategy="binned")
m.explain("formatted")

sc.setJobDescription("step3: binned match_rules")
t = time.time()
n = m.count()
print("matches", n, "seconds", round(time.time() - t, 1))
```

For the full year, keep the session open afterwards: the naive full year never finished, so a
binned count is the first full-year number of matches.

### What to look for in the UI

- **SQL tab** → `step3: binned match_rules`: the join is
  `SortMergeJoin [ip_bucket, protocol], [rule_ip_bucket, rule_protocol]` (or a broadcast). Find
  the `Generate explode(...)` node on the rule side: rows in = rows out with /24 buckets.
  Rows out of the join (candidates) must be the same as in the naive run for January: 88,374.
- **Stages tab** → the join stage: how many tasks now (16 shuffle partitions, perhaps fewer
  after AQE), and task min / median / max. The busiest /24 block (6,489 rule rows) may make one
  task slower than the rest. Did AQE split anything (`AQEShuffleRead` "skewed" in the plan)?
- **Matches:** January must be **79,486**, the naive result. Any other number is a bug.

### Results

Measured on 2026-12-15, GitHub Codespaces (2 cores, 8 GB), SMALL profile, default settings of
`local_spark` (4 GB driver, broadcasts allowed). January was measured twice: before and after the
`shuffle_merge` hint on the membership join (step 4 of `match_rules`), added after the full-year
run ran out of memory (see `docs/optimization-notes.md`). The full year needed a 2 GB driver
heap on this machine as well (same section); its numbers come from the Spark event log of that
run, because the UI dies with the JVM.

| What | Jan, before the hint | Jan, with the hint | Full year, with the hint |
|---|---|---|---|
| Matches | 79,486 (= naive) | 79,486 (= naive) | 937,049 |
| Candidate pairs (range-join output) | 88,374 (= naive) | 88,374 | 1,040,883 |
| Range join (after AQE) | `BroadcastHashJoin [ip_bucket, protocol]`: AQE broadcast the events (77,833 rows, 7.7 MB shuffled) | same | shuffle join: both sides read from the shuffle (919,582 events + 387,992 rule rows); too big for AQE to broadcast |
| Membership semi-join | `BroadcastHashJoin LeftSemi`, 1,986,735 memberships broadcast (320 MiB) | `SortMergeJoin`: both sides shuffled (memberships 106 MiB) | `SortMergeJoin`: 3,027,618 rows read, 937,049 out |
| Total time of `m.count()` | **34.1 s** | **54.7 s** | **96.7 s** (2 GB heap); 92.5 s and 145.0 s in two 4 GB runs, see below |
| Range-join stage | 3.8 s of task time, 2 tasks | 2.9 s, 2 tasks | 36.5 s, 3 tasks: min / median / max 1.9 / 15.3 / 19.3 s |
| Total task time / slowest stages | 40.4 s: memberships read + dedup 18 s, events read + dedup 13 s | 42.7 s: membership semi-join 11.1 s (sorts 2.08M rows), events 9.1 s, memberships read 7.7 s + shuffle 5.4 s | 142.5 s: range join 36.5 s, events read + dedup 33 s, membership semi-join 15.7 s, memberships 15.4 s; no spill, GC ~1.5 s |
| Naive time on the same data | 585.6 s | 585.6 s | did not finish (~1 h 45 min estimated) |

**Reading it.**
- **Binning removed the range join as a cost:** ~571 s of join stage became ~3 s, with exactly the
  naive matches and candidates.
- **The hint costs ~20 s of wall time on January** but only ~2 s of task time: the semi-join now
  waits for two shuffles and sorts 2M rows in 3 tasks, instead of probing a broadcast table that
  was built in parallel with other work. That is the price of not holding every membership in
  memory; on the full year, without the hint, the run did not survive.
- **The bottleneck is now silver**, mostly the 2M memberships, not matching. Session 5 writes
  silver once to Delta, so this cost moves to the silver job.
- **Full year: ~97 s instead of ~1 h 45 min (estimated) for the naive join.** The range join is
  again the largest stage (36.5 s of task time for ~1.1 × 10⁹ comparisons at ~22 ns, as
  predicted in §4), with mild skew between its 3 tasks (max 19.3 s vs median 15.3 s).
- **Four full-year runs at the default 4 GB heap gave three different outcomes:** 92.5 s, 145.0 s
  (Spark UI open in a browser; the JVM was terminated right after the count), and one run
  terminated mid-query. With a 2 GB heap it completed with memory to spare. Times on a machine
  this close to its memory limit are noisy; see `docs/optimization-notes.md`.
