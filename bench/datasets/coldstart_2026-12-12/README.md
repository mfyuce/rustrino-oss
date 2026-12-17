# Isolated cold starts (2026-12-12)

Three fresh pods per engine on the production cluster, no queries issued.
Trino at -Xmx20G (production image): once `/v1/info` reports `starting:false`, 120 s idle, a forced
`jcmd GC.run`, 15 s, then `jcmd GC.heap_info` and `VmRSS` of the JVM process.
Rustrino (current production build): `VmRSS`/`VmHWM` read 120 s after the pod reports ready.
Table 2 (cold-start row) reports the median of the three runs per engine.
