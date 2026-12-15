# Matching, Step 2: watch the naive range join struggle

Goal: run the naive `match_rules` (`src/netusage/transforms/matching.py`) on SMALL data with the
Spark UI open, read its plan, see where the work goes, and record the **"before" numbers** that
the binned version (Step 3) will be compared against in `docs/optimization-notes.md`.

**Run it on Linux** (GitHub Codespaces or WSL). The generator, the bronze job and every Spark
file write fail on native Windows without Hadoop's `winutils`.

---

## 1. Choose: one month or the full year

| Option | When | Expected total time |
|---|---|---|
| **A. One month** (January) | Short time window; enough to see the plan and the skew | about 5 min |
| **B. Full year** (365 days + 3 late days) | When you can let it run; these are the official "before" numbers | estimated 10–20 min; **actually did not finish in ~1 h** (see §6) |

Both read the same SMALL landing data. Only the bronze job's date range differs, so A is the same
experiment with about 1/12 of the events and fewer resolution states.

### Time estimate (made before the run; it turned out wrong, see §6)

Fixed costs:
- Generator, SMALL profile: about 1 min (measured in an earlier session).
- Bronze job over the whole year: not measured; guess 1–3 min. One month: well under 1 min.
- Silver build and Spark startup: 30–60 s.

The naive join is the uncertain part. Its cost grows with
**events × `rule_access` rows of the same protocol**:

| | Events | `rule_access` rows | Comparisons (≈ E × R / 2) |
|---|---|---|---|
| TINY, 7 days (**measured**) | 19k | 913 | ~9 million: seconds (whole run ~29 s) |
| SMALL, full year (**estimated**) | 1M | ~20–40k | ~10–20 billion |
| SMALL, one month (estimated) | ~85k | fewer than the full year | ~1 billion or less |

- The `rule_access` rows are an extrapolation, not a measurement. TINY has 1.5 rows per rule over
  7 days. Over a year, unstable resources accumulate more resolution states, so 1.5–3 rows per
  rule are assumed for 12,000 rules.
- The default Codespace has **2 cores**: at most 2 tasks run at the same time.
- At roughly 20–50 ns per comparison, the full-year join takes about **3–8 min**. It could be more
  if AQE or memory pressure surprises us.

If the full-year count is still running after ~15 min, stop it with **Ctrl+C**. A join that does
not finish is also a result: note how far it got (progress bar or Stages tab).

---

## 2. Prepare the data

```bash
# SMALL landing data: 1M events in 365 daily batches (~1 min). Replaces whatever is in data/landing.
uv run python -m netusage.generator --profile small

# Option A: one month
uv run python -m netusage.jobs.bronze --start 2025-01-01 --end 2025-01-31

# Option B: full year (landing runs 3 days past Dec 31 so late events still land)
uv run python -m netusage.jobs.bronze --start 2025-01-01 --end 2026-01-03
```

Notes:
- The generator always writes the whole year; the bronze range decides what matching sees.
- `data/` is gitignored and holds one dataset at a time. To get back to TINY later:
  `rm -rf data/landing data/bronze`, then the TINY commands from `docs/spark-ui.md`.
  The `rm` matters: the bronze job replaces only the dates it is given, so SMALL days outside
  the TINY range would stay in bronze. Starting from an empty `data/` avoids mixing profiles.
- Before switching from A to B, just run the bronze job again with the full range: bronze
  replaces each date's slice, so January is not duplicated.

---

## 3. Run naive matching with the Spark UI open

Start Python and **keep it open**: the UI lives exactly as long as this prompt does.

```bash
uv run python
```

```python
from netusage import config as C, io
from netusage.session import local_spark
from netusage.transforms import silver as S
from netusage.transforms.matching import match_rules

spark = local_spark("step2-naive")
sc = spark.sparkContext
print(sc.uiWebUrl)  # usually ...:4040

read = lambda name: io.read_delta(spark, io.table_target(C.LOCAL_BRONZE_PATH, name))

all_users = S.latest_snapshot(read("users"))
groups = S.ad_groups(read("ad_group"))
access = S.rule_access(
    S.vpn_rules(read("vpn_rules")), S.resolution_states(read("resource_resolution"))
)
events = S.traffic_events(read("traffic_logs"), all_users)
members = S.group_members(read("ad_group_membership"), groups, all_users)
m = match_rules(events, access, members, S.users(read("users")), groups)

# Input sizes: they explain the time (comparisons ≈ events × access rows / 2)
sc.setJobDescription("step2: input sizes")
print("events", events.count(), "rule_access", access.count())

m.explain("formatted")  # plan BEFORE running (AQE may change it at run time)

sc.setJobDescription("step2: naive match_rules")
import time
t = time.time()
n = m.count()
print("matches", n, "seconds", round(time.time() - t, 1))
```

Open the UI: **Ports** tab → **4040 "Spark UI"** → globe icon. In WSL: `http://localhost:4040`.
If `uiWebUrl` shows 4041, an old session is still running somewhere; use that port.

When done: `spark.stop()`, then `exit()`.

---

## 4. What to look for

**SQL / DataFrame tab** → the query `step2: naive match_rules`:
- Find the join whose condition contains `destination_ip >= ip_start ...`.
  - **Before AQE** (`explain` in the terminal): expected `SortMergeJoin [protocol], [rule_protocol]`,
    with `Exchange hashpartitioning(protocol, 16)` under it. That is what ran on TINY.
  - **After AQE** (final plan in the UI): still a SortMergeJoin, or did AQE switch it to a
    `BroadcastHashJoin` because the rule side is small? Either is possible at SMALL.
- Rows going in and out of that join: events in, candidates out (before the membership
  semi-join), matches at the end.

**Stages tab** → the stage that runs the join → task list and summary metrics:
- If it is a SortMergeJoin: expect **min and median near 0 and max far above them**. Only
  2 of the post-shuffle partitions hold data (one per protocol: TCP and UDP); the rest are empty
  or tiny.
- If it is a BroadcastHashJoin: the work is spread evenly across tasks (no skew), but the total
  time is still high: every event is still compared with every rule of its protocol.

**Skew, even on 2 cores** (corrected after the run): the expectation was that with 2 cores the
2 heavy tasks would run in parallel, so the skew would barely matter. Wrong for this data:
TCP and UDP are not equal. About 90% of rules and events are TCP, so the TCP task gets ~99% of
the comparisons; the UDP task finishes quickly and one of the two cores sits idle for the rest
of the run. On a cluster with, say, 100 cores, 99 would sit idle. Binning (Step 3) fixes both:
fewer comparisons, and many more join keys to spread the work.

---

## 5. Write down (the "before" numbers)

| What | Option A (1 month) | Option B (full year) |
|---|---|---|
| Bronze `traffic_logs` rows / days | | 1,004,969 / 368 |
| Silver events (`events.count()`) | | 949,861 |
| Usable events, TCP / UDP | | 863,484 / 83,943 |
| `rule_access` rows | | 387,992 (11,416 silver rules: ~34 rows per rule) |
| Usable `rule_access` rows, TCP / UDP | | 346,467 / 41,525 |
| Comparisons in the join (≈ events × access rows, same protocol) | | TCP ≈ 3.0 × 10¹¹, UDP ≈ 3.5 × 10⁹ |
| Matches | | unknown (did not finish) |
| Join strategy before AQE / after AQE | | `SortMergeJoin` on protocol / same, AQE coalesced to **2** partitions |
| Total time of `m.count()` | | **did not finish**: killed after ~60 min |
| Join stage: duration | | stage 225, killed at 56+ min, 1/2 tasks done |
| Join stage: tasks | | UDP task finished; TCP task ran 55+ min at ~100% of one core |
| Shuffle read of the join stage | | 3.2 MiB in total (shuffle write 1,199 KiB from the finished task) |

These numbers go into `docs/optimization-notes.md` (created in Step 5) next to the binned
version's numbers on the **same** data. The usable counts are measured before the user and
group lookups (`_usable_events`, `_usable_rule_access`), so the comparison counts are upper
bounds; the lookups remove only a few percent.

---

## 6. Results: full year (Option B), 2026-12-15

Run in GitHub Codespaces (2 cores, 8 GB), SMALL profile, bronze loaded for 2025-01-01 to
2026-01-03.

**What happened.** `m.count()` ran for about an hour without finishing and was killed (the
"(kill)" link of stage 225 in the Stages tab). The join stage had AQE-coalesced to 2 tasks,
one per protocol: the UDP task finished, the TCP task was still running.

**Stuck or working?** The UI gives no progress inside a task: a task reads its whole shuffle
input when it starts (3.2 MiB here), and its output metrics are reported mostly when it ends. So
the Shuffle Read column never moves. The JVM was checked instead:
- `top`: one `java` process at ~96% CPU, i.e. one core busy (2 cores = 200%).
- Thread dump (`jstack <pid>`, twice, 3 s apart): the TCP task was `RUNNABLE` inside
  `GeneratedIteratorForCodegenStage18` (whole-stage codegen fuses the range join, the membership
  semi-join and the partial dedup into one loop), with CPU time 3,376 s out of 3,530 s elapsed,
  growing by ~3 s between the two dumps. A stuck task would be `WAITING`/`BLOCKED` with
  constant CPU time.
- GC (`jstat -gcutil <pid>`): 2.4 s of garbage collection in total, memory not full. No memory
  pressure: the time was pure comparisons.

**Why the estimate was wrong (10–20 min estimated, more than 1 h measured).**
1. **`rule_access` is ~10× larger than assumed:** 387,992 rows (about 34 per rule), not
   20–40k. Resolution states accumulate over a year, and each state can hold several ranges.
   (The plan's rough estimate of ~30 rows per rule at FULL scale was closer.)
2. **The skew is between unequal protocols:** about 90% TCP, so the TCP partition holds ~99%
   of the comparisons (3.0 × 10¹¹ vs 3.5 × 10⁹ for UDP), and only one core works.
3. Rate: the TCP task did not finish 3.0 × 10¹¹ pairs in 3,376 s of CPU, so a pair cost on
   average **more than ~11 ns**. The estimate assumed 20–50 ns but far fewer pairs.

**Lessons.**
- Measure the inputs **before** estimating a join: `groupBy(<join key>).count()` on both sides
  gives the comparison count of an equi-join on that key in a minute.
- A join keyed on a column with 2 values has at most 2 busy tasks, and with unequal values,
  effectively 1.
- "Is it stuck?": CPU time in `top` or a thread dump, not the Spark UI's shuffle metrics.
- Shuffle size says nothing about the cost of a join: 3.2 MiB of input became an hour of CPU.

**Next:** Option A (one month) for a "before" number that finishes, then Step 3 (binning).
