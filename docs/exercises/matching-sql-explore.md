# Matching: explore the rows with Spark SQL

Goal: look at the actual rows the matching join works on, with SQL, to see **where the naive
range join explodes**: one event is paired with every rule row of its protocol, and the range
conditions throw almost all of them away. Also a first look at what binning (Step 3) would do.

Companion of `docs/exercises/matching-step2-naive.md` (the timed run of the same join).

Why Spark SQL and not a desktop SQL client (DBeaver, …): a client needs a database server, and
here there is only a Python process. Spark SQL runs on the same engine as the pipeline, so the
plans, join strategies and Spark UI are the real ones. SQL and DataFrame code compile to the same
plans (`spark.sql(...).explain()` shows them).

**Run it on Linux** (GitHub Codespaces or WSL), like everything with Spark in this project.

---

## 1. The data it needs

The queries build silver **in memory** from the **bronze Delta tables** in `data/bronze/`
(silver is not written to disk until Session 5). Bronze needs these 6 tables:

| Bronze table | Used for |
|---|---|
| `traffic_logs` | silver `traffic_events` |
| `users` | the unknown-user flag on events |
| `vpn_rules` | silver `vpn_rules`, then `rule_access` |
| `resource_resolution` | silver `resolution_states`, then `rule_access` |
| `ad_group`, `ad_group_membership` | only if you extend the queries to group membership (§5) |

The numbers in this guide come from the **SMALL profile, bronze loaded for January 2025**
(Option A of the Step 2 exercise). Other data works too; only the counts change.

### Check what is there

```bash
ls data/bronze/      # expect: ad_group  ad_group_membership  apps  ingest_audit
                     #         resource_resolution  traffic_logs  users  vpn_rules
ls data/landing/     # the generator's output, which bronze is loaded from
```

Which profile and which dates? In Python (after the setup in §2):

```python
read("traffic_logs").selectExpr("min(batch_date)", "max(batch_date)", "count(*)").show()
read("vpn_rules").selectExpr("count(DISTINCT sys_id) AS rules").show()
```

- Rules ≈ 12,000: SMALL profile. Rules ≈ 600: TINY profile.
- `min`/`max(batch_date)`: the days loaded into bronze. January only: 2025-01-01 to 2025-01-31.

### Create it if it is missing

```bash
# SMALL landing data: 1M events over 2025 (~1 min). Skip if data/landing already holds SMALL.
uv run python -m netusage.generator --profile small

# Bronze for January only, from empty (the bronze job replaces only the dates it is given)
rm -rf data/bronze
uv run python -m netusage.jobs.bronze --start 2025-01-01 --end 2025-01-31
```

Faster alternative for a first look: TINY (seconds), with smaller and less dramatic numbers:

```bash
rm -rf data/landing data/bronze
uv run python -m netusage.generator --profile tiny --days 7
uv run python -m netusage.jobs.bronze --start 2025-01-01 --end 2025-01-07
```

---

## 2. Start a session and register the views

```bash
uv run python
```

```python
from netusage import config as C, io
from netusage.session import local_spark
from netusage.transforms import silver as S

spark = local_spark("sql-explore")
print(spark.sparkContext.uiWebUrl)  # Spark UI, usually port 4040 (Ports tab in Codespaces)

read = lambda name: io.read_delta(spark, io.table_target(C.LOCAL_BRONZE_PATH, name))
q = lambda sql, n=20: spark.sql(sql).show(n, truncate=False)  # run SQL and print n rows

# Silver DataFrames, registered as SQL views (lazy: nothing is computed yet)
all_users = S.latest_snapshot(read("users"))
S.traffic_events(read("traffic_logs"), all_users).createOrReplaceTempView("events")
S.rule_access(
    S.vpn_rules(read("vpn_rules")), S.resolution_states(read("resource_resolution"))
).createOrReplaceTempView("rule_access")
```

A temp view is a name for a DataFrame's plan, not a copy of the data: every query that uses
`events` re-runs the silver transform behind it. That is fine at this size.

`q(...)` on a `CREATE ...` statement prints an empty table (`++ || ++`): the statement returns
no rows. That is expected.

The usable-row filters, the same ones `matching.py` applies (`_usable_events`,
`_usable_rule_access`):

```python
q("""CREATE OR REPLACE TEMP VIEW usable_events AS
     SELECT event_id, event_ts, user_email, destination_ip, destination_port, protocol
     FROM events WHERE NOT is_corrupt AND NOT is_unknown_user AND event_id IS NOT NULL""")

q("""CREATE OR REPLACE TEMP VIEW usable_access AS
     SELECT * FROM rule_access
     WHERE has_resolution AND port_spec_valid AND ip_range_valid AND period_valid
       AND NOT is_corrupt""")
```

A helper to show IPs as `10.0.3.7` instead of the integer `167772935` (silver stores IPs as
64-bit integers so ranges can be compared):

```python
q("""CREATE OR REPLACE TEMPORARY FUNCTION ip_str(ip BIGINT) RETURNS STRING
     RETURN concat_ws('.',
       CAST(shiftright(ip, 24) & 255 AS STRING), CAST(shiftright(ip, 16) & 255 AS STRING),
       CAST(shiftright(ip, 8) & 255 AS STRING),  CAST(ip & 255 AS STRING))""")
```

`shiftright(ip, 8)` divides by 256 (drops the last octet); `& 255` keeps the lowest 8 bits.

---

## 3. One event, step by step

Pick one TCP event:

```python
q("""CREATE OR REPLACE TEMP VIEW one_event AS
     SELECT * FROM usable_events WHERE protocol = 'TCP' ORDER BY event_id LIMIT 1""")
q(
    "SELECT event_id, event_ts, protocol, ip_str(destination_ip) AS ip, destination_port FROM one_event"
)
```

### The funnel: what the naive join does for this one event

The join key is the protocol only (like `grants_event()`'s one equality). Each range condition
is computed as a boolean column, then counted cumulatively:

```python
q("""WITH pairs AS (
       SELECT a.*,
              e.destination_ip   BETWEEN a.ip_start   AND a.ip_end    AS ip_ok,
              e.destination_port BETWEEN a.port_start AND a.port_end  AS port_ok,
              e.event_ts >= a.first_seen
                AND (a.last_seen IS NULL OR e.event_ts < a.last_seen) AS time_ok
       FROM one_event e JOIN usable_access a ON e.protocol = a.protocol  -- the only join key
     )
     SELECT count(*)                                AS 1_pairs_same_protocol,
            count_if(ip_ok)                         AS 2_ip_in_range,
            count_if(ip_ok AND port_ok)             AS 3_and_port_in_range,
            count_if(ip_ok AND port_ok AND time_ok) AS 4_and_valid_at_event_time
     FROM pairs""")
```

Result on SMALL, January (event `evt0000000004`, TCP to `10.128.165.137:443`):

```
1_pairs_same_protocol  2_ip_in_range  3_and_port_in_range  4_and_valid_at_event_time
               346467              1                    1                          1
```

**This is the explosion.** The join key pairs the event with all 346,467 TCP rule rows; the IP
condition rejects all of them but one. The naive join does this for each of the ~71k TCP events
of the month: ~2.5 × 10¹⁰ pairs, which is the ~10 minutes of the Step 2 run.

### The rows that survive

```python
q(
    """SELECT a.rule_sys_id, a.app_sys_id, a.state_id,
            ip_str(a.ip_start) AS ip_start, ip_str(a.ip_end) AS ip_end,
            a.port_start, a.port_end, a.first_seen, a.last_seen, a.ad_group_name
     FROM one_event e JOIN usable_access a
       ON e.protocol = a.protocol
      AND e.destination_ip   BETWEEN a.ip_start   AND a.ip_end
      AND e.destination_port BETWEEN a.port_start AND a.port_end
     ORDER BY a.rule_sys_id, a.first_seen""",
    30,
)
```

The time condition is left out on purpose, so you also see the resource's other resolution
states (other periods). Add the `event_ts` condition from the funnel to keep only the state
valid at the event's instant.

---

## 4. Variations

- **More events:** change `LIMIT 1` to `LIMIT 100` in `one_event`: about 35 million pairs, a
  few seconds. Rename the funnel's view if you want to keep both.
  **Do not remove the `LIMIT`:** without it you run the whole naive join again (~10 minutes for
  one month, ~1 h 45 min for the year).
- **The plan:** `spark.sql("""...funnel query...""").explain()`. With one event, Spark
  broadcasts the 1-row side: a `BroadcastHashJoin` on protocol, not the `SortMergeJoin` of the
  full run. The join key and the post-join condition are the same.
- **Preview of binning (Step 3):** how many rule rows share a /24 block of IP addresses.

  ```python
  q("""SELECT protocol,
              count(DISTINCT shiftright(ip_start, 8)) AS buckets,
              count(*) AS rows,
              round(count(*) / count(DISTINCT shiftright(ip_start, 8)), 1) AS rows_per_bucket
       FROM usable_access GROUP BY protocol""")
  ```

  On SMALL: TCP 2,529 blocks with 137 rows each on average (UDP 595 blocks, ~70 rows). With the
  join key `(protocol, block)`, an event would be compared with ~137 rows instead of 346,467.
  This uses `ip_start` only, which is exact here because every subnet is /24 or smaller
  (`SUBNET_PREFIX_LENGTHS` in `config.py`), so no range spans two blocks.
- **The busiest blocks** (the skew binning will still have):

  ```python
  q("""SELECT protocol, ip_str(shiftleft(shiftright(ip_start, 8), 8)) AS block, count(*) AS rows
       FROM usable_access GROUP BY protocol, shiftright(ip_start, 8)
       ORDER BY rows DESC LIMIT 10""")
  ```

  On SMALL the busiest TCP block, `10.128.135.0/24`, holds 6,489 rule rows, about 47× the
  average of 137: an event to that block would still be compared with ~6,500 rows. Binning
  removes most of the work, not the unevenness between blocks.

---

## 5. Going further: the group membership

The funnel stops at the range conditions. `match_rules` then keeps only pairs whose user is in
the rule's AD group (`docs/architecture.md` §3, steps 1–4). To follow it in SQL, register the
other silver tables too:

```python
groups = S.ad_groups(read("ad_group"))
groups.createOrReplaceTempView("ad_groups")
S.users(read("users")).createOrReplaceTempView("users")  # active users only
S.group_members(read("ad_group_membership"), groups, all_users).createOrReplaceTempView(
    "group_members"
)
```

Then: event `user_email` → `users.email` → `users.sys_id` = `group_members.member_id`;
`group_members.group_id` = `ad_groups.group_id`, whose `(name, domain)` is the rule's
`(ad_group_name, ad_group_domain)`.

---

## 6. When done

`spark.stop()`, then `exit()`. A forgotten session keeps a JVM running (check with
`ps aux | grep java`).
