# W7: whole-subplan pushdown (2026-12-15)
Engine branch `exp/w7-federation` (5cb90c6, from 0cde0d0), toggle `RUSTRINO_FEDERATION=1`, aarch64 server,
no CPU/memory limit, one client, median of 5. 15 queries: pushdown off, on, and the source directly
(`w7_correct.sh`, `w7_correct_{pg,sqlite}.json`).

| PostgreSQL, ms | off | on | direct |
|---|---|---|---|
| q1 filter | 30.5 | 18.3 | 12.4 |
| q2 group-by | 308.4 | 83.4 | 77.4 |
| q3 group-by | 348.9 | 95.2 | 87.8 |

SQLite: q2 369.5 -> 128.0, but q3 471.8 -> 772.6 and the same-source join 478.8 -> 1253.7 (slower).

**Not adoptable as is.**
1. WRONG RESULT, silent: q4 (cross-source join) counts 1,000,000 events instead of 150,000. datafusion-federation
   0.5.3 `VirtualExecutionPlan` accepts parent filters (`PushedDown::Yes`) and hands them to `SQLExecutor::execute`,
   whose vendored implementation ignores `_filters`; the filter is applied nowhere.
2. Grouping by a CASE expression fails with a schema error (both sources).
3. Semantics move to the source: CAST(double AS INT) rounds in PostgreSQL, truncates in DataFusion; integer
   division by zero is NULL in SQLite, an error in DataFusion.
The planned budget sweep (ARM, CPE) was NOT run: pointless for a build that returns wrong results.
