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
| **B. Full year** (365 days + 3 late days) | When you can let it run; these are the official "before" numbers | about 10–20 min, **uncertain** |

Both read the same SMALL landing data. Only the bronze job's date range differs, so A is the same
experiment with about 1/12 of the events and fewer resolution states.

### Time estimate (not measured yet; replace it with your numbers)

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

**Why the skew barely hurts *here*:** with 2 cores, the 2 heavy tasks run in parallel anyway,
so the wall-clock cost is the **number of comparisons**, not the skew. On a cluster with, say,
100 cores, 98 would sit idle while 2 do everything. Binning (Step 3) fixes both: fewer
comparisons, and many more join keys to spread the work.

---

## 5. Write down (the "before" numbers)

| What | Option A (1 month) | Option B (full year) |
|---|---|---|
| Events (`events.count()`) | | |
| `rule_access` rows | | |
| Matches | | |
| Join strategy before AQE / after AQE | | |
| Total time of `m.count()` | | |
| Join stage: duration | | |
| Join stage: task min / median / max | | |
| Shuffle read of the 2 heavy tasks | | |

These numbers go into `docs/optimization-notes.md` (created in Step 5) next to the binned
version's numbers on the **same** data.
