# RUN 2026-09-02 evidence: Trino restart at concurrency=2 (2 GiB budget)

## Provenance

Extracted verbatim on 2026-09-18 from the Claude Code session transcripts of
the 2026-09-02 equal-memory-budget run (`membudget-bench.py`, manifests in
`k8s/`, results `results/membudget_*_2Gi.csv`):

* Main session and the subagent session that ran the experiment (local transcript files, not shipped).

All timestamps below are UTC on 2026-09-02, as recorded in the transcripts
(read with `python3`, line by line, matching on tool-call/tool-result JSON
objects). This file only reports what those two files contain; nothing below
is inferred beyond simple arithmetic that is called out as such. The
transcripts store `Monitor` event text inside an XML wrapper that HTML-escapes
`>` as `&gt;`; that is decoded back to `>` below for readability, and internal
whitespace in polled `/proc/1/status` lines is normalized to single spaces.
No other characters were changed. Hostnames, addresses, namespaces and image
paths are replaced by placeholders.

## (a) Sanity run of the heavy query, direct against the pod

This is a one-off, separate script, run once before the harness ramp started,
to check the query even completes. It is not part of `membudget-bench.py`.

Command (fork subagent, `Bash`, issued 13:44:10.876Z; it exceeded the tool's
120s synchronous limit and was moved to a background task `bvpti721v`):

```
cd <repo-path>
python3 -c "
import urllib.request, json, time
sql = open('bench/membudget/heavy_trino.sql').read().strip()
req = urllib.request.Request('http://grafana-host:31957/v1/statement', data=sql.encode(), headers={'X-Trino-User':'membudget'})
t0=time.time()
with urllib.request.urlopen(req, timeout=90) as r:
    doc = json.loads(r.read())
n=0
while True:
    n+=1
    if doc.get('error'):
        print('ERROR:', doc['error']); break
    nxt = doc.get('nextUri')
    if not nxt:
        print('DONE rows:', doc.get('data'))
        break
    with urllib.request.urlopen(nxt, timeout=90) as r:
        doc = json.loads(r.read())
print('polls=', n, 'elapsed=', time.time()-t0)
"
```

Output (fetched via `Read` on the background task's output file, 13:49:30.660Z
tool call / 13:49:30.770Z result):

```
DONE rows: None
polls= 263 elapsed= 270.00863218307495

[exited with code 0]
```

This single run is the only source for the "270 s" figure. `membudget-bench.py`
records no per-query or per-step wall-clock time at all (see Reconciliation).

## (b) Watcher script (Monitor task `b6oqhjyaq`) and its events, in order

Launched by the fork subagent at 13:54:41.425Z, named "Watch Trino throwaway
pod for OOM-kill (restart) or ramp completion". This is a `Monitor`-tool
background shell loop, independent of `membudget-bench.py`:

```bash
export KUBECONFIG=~/.kube/<cluster>.config
prev=-1
while true; do
  restarts=$(kubectl get pod -n monitoring trino-membudget-2gi-5b5554f8c6-tbnh6 -o jsonpath='{.status.containerStatuses[0].restartCount}' 2>/dev/null)
  rss=$(kubectl exec -n monitoring trino-membudget-2gi-5b5554f8c6-tbnh6 -- sh -c "grep VmRSS /proc/1/status" 2>/dev/null)
  if [ "$restarts" != "$prev" ]; then
    echo "restart_count_changed: $prev -> $restarts | $rss"
    prev=$restarts
  fi
  if [ "$restarts" != "0" ]; then
    echo "TRINO_CRASHED restarts=$restarts"
    break
  fi
  if grep -q "SUMMARY" /tmp/.../scratchpad/trino_ramp.log 2>/dev/null; then
    echo "RAMP_FINISHED"
    cat /tmp/.../scratchpad/trino_ramp.log
    break
  fi
  echo "poll restarts=$restarts $rss"
  sleep 20
done
```

Every distinct event it emitted, in order (each line below is one Monitor
notification):

```
13:54:43.549Z  restart_count_changed: -1 -> 0 | VmRSS: 1875652 kB
               poll restarts=0 VmRSS: 1875652 kB
13:55:03.947Z  poll restarts=0 VmRSS: 1883244 kB
13:55:24.668Z  poll restarts=0 VmRSS: 1916892 kB
13:55:45.930Z  poll restarts=0 VmRSS: 1951192 kB
13:56:07.180Z  poll restarts=0 VmRSS: 1952056 kB
13:56:28.380Z  poll restarts=0 VmRSS: 1952224 kB
13:56:49.059Z  poll restarts=0 VmRSS: 2074264 kB
13:57:09.548Z  poll restarts=0 VmRSS: 2080572 kB
13:57:29.725Z  restart_count_changed: 0 -> 1 | VmRSS: 89136 kB
               TRINO_CRASHED restarts=1
13:57:29.731Z  [stream ended; status=completed]
```

## (c) Harness's own step/summary output (Trino, budget=2Gi)

`membudget-bench.py --engine trino --budget 2Gi --ramp 1,2 --step-seconds 30
--error-threshold 0.20 --query-timeout 120 --out ../results/membudget_trino_2Gi.csv`
was launched in the background (Bash task `buycragnz`, 13:50:28.703Z),
redirecting stdout/stderr to a scratch log. A second, separate `Monitor` task
`bwl2iybn3` ("Watch Trino equal-budget ramp for step completions and final
summary", launched 13:50:58.080Z) polled that log and, at 13:57:30.391Z,
`cat`-ed it in full once `SUMMARY` appeared:

```
RAMP-COMPLETE
# engine=trino budget=2Gi pod=trino-membudget-2gi-5b5554f8c6-tbnh6 base_restarts=0
conc=1    ok=1      err=0      rate=0.000 rss=1832.2MB restarts=0
conc=2    ok=0      err=2      rate=1.000 rss=-1.0MB restarts=0 DEGRADED
SUMMARY engine=trino budget=2Gi max_sustained_concurrency=1 failure=error_threshold@conc=2 out=../results/membudget_trino_2Gi.csv
```

("RAMP-COMPLETE" is the watcher's own echo, not the harness's. The four lines
from `# engine=...` through `SUMMARY ...` are `membudget-bench.py`'s own
stderr output, unmodified — they match its `print()` calls exactly.) This is
the same content later written to `results/membudget_trino_2Gi.csv`.

For comparison, the Rustrino side's own step/summary output is in (e) below.

## (d) kubectl get pod / describe pod, showing the restart

Command (fork subagent, `Bash`, issued 13:57:55.559Z):

```
export KUBECONFIG=~/.kube/<cluster>.config
cat .../bench/results/membudget_trino_2Gi.csv
echo "---pod state now---"
kubectl get pod -n monitoring -l app=trino-membudget-2gi
echo "---pod events (last 15)---"
kubectl describe pod -n monitoring -l app=trino-membudget-2gi 2>&1 | tail -25
```

Output (13:57:57.697Z; `describe pod` was piped through `tail -25`, so the top
of that output, e.g. `Name:`/`Node:`/`Labels:`, is not present in what was
captured — this is the harness/session's own truncation, not an omission made
for this file):

```
budget,engine,concurrency,ok,err,error_rate,rss_before_mb,rss_peak_mb,restarts,crashed,top_err
2Gi,trino,1,1,0,0.0,1654.8,1832.2,0,False,
2Gi,trino,2,0,2,1.0,1832.2,-1.0,0,False,RemoteDisconnected
---pod state now---
NAME                                   READY   STATUS    RESTARTS      AGE
trino-membudget-2gi-5b5554f8c6-tbnh6   1/1     Running   1 (30s ago)   15m
---pod events (last 15)---
    Name:      trino-configmap
    Optional:  false
  schemas-volume:
    Type:      ConfigMap (a volume populated by a ConfigMap)
    Name:      schemas-volume-coordinator
    Optional:  false
  kube-api-access-6trm8:
    Type:                    Projected (a volume that contains injected data from multiple sources)
    TokenExpirationSeconds:  3607
    ConfigMapName:           kube-root-ca.crt
    Optional:                false
    DownwardAPI:             true
QoS Class:                   Guaranteed
Node-Selectors:              kubernetes.io/hostname=<node-name>
Tolerations:                 node.kubernetes.io/not-ready:NoExecute op=Exists for 300s
                             node.kubernetes.io/unreachable:NoExecute op=Exists for 300s
Events:
  Type     Reason                           Age                From               Message
  ----     ------                           ----               ----               -------
  Normal   Scheduled                        15m                default-scheduler  Successfully assigned monitoring/trino-membudget-2gi-5b5554f8c6-tbnh6 to <node-name>
  Warning  SyncError                        15m                pod-syncer         Error syncing: patch host object: update object status: Operation cannot be fulfilled on pods "trino-membudget-2gi-5b5554f8c6-tbnh6-x-<namespace>": the object has been modified; please apply your changes to the latest version and try again
  Normal   Pulled                           30s (x2 over 15m)  kubelet            spec.containers{trino-coordinator}: Container image "<registry>/trino:1h-rollup-20260827-v2" already present on machine
  Normal   Created                          30s (x2 over 15m)  kubelet            spec.containers{trino-coordinator}: Created container: trino-coordinator
  Normal   Started                          30s (x2 over 15m)  kubelet            spec.containers{trino-coordinator}: Started container trino-coordinator
  Warning  FailedToRetrieveImagePullSecret  8s (x19 over 15m)  kubelet            Unable to retrieve some image pull secrets (<pull-secret>); attempting to pull the image may not succeed.
```

## (e) Rustrino side of the same experiment

Rustrino's ramp for the same 2 GiB budget ran earlier in the same session, in
the foreground — no backgrounding or Monitor watcher was needed for it
(fork subagent, `Bash`, command issued 13:48:10.454Z, result 13:49:24.071Z):

```
cd <repo-path>
python3 membudget-bench.py \
  --engine rustrino \
  --endpoint http://grafana-host:30770/query \
  --pod rustrino-membudget-2gi-84c4b6c56-s2pzr --namespace monitoring \
  --budget 2Gi \
  --query-file heavy_rustrino.sql \
  --ramp 1,2,4,8 --step-seconds 30 \
  --error-threshold 0.20 --query-timeout 60 \
  --out ../results/membudget_rustrino_2Gi.csv 2>&1
```

Output:

```
# engine=rustrino budget=2Gi pod=rustrino-membudget-2gi-84c4b6c56-s2pzr base_restarts=0
conc=1    ok=3      err=0      rate=0.000 rss=440.6MB restarts=0
conc=2    ok=2      err=69     rate=0.972 rss=380.4MB restarts=0 DEGRADED

SUMMARY engine=rustrino budget=2Gi max_sustained_concurrency=1 failure=error_threshold@conc=2 out=../results/membudget_rustrino_2Gi.csv
```

Final confirmation, read back near the end of the session (command
13:58:11.825Z, result 13:58:15.096Z):

```
VmRSS:    361872 kB
budget,engine,concurrency,ok,err,error_rate,rss_before_mb,rss_peak_mb,restarts,crashed,top_err
2Gi,rustrino,1,3,0,0.0,233.9,440.6,0,False,
2Gi,rustrino,2,2,69,0.9718,440.6,380.4,0,False,IncompleteRead
```

**cpu.stat / nr_throttled / throttled_usec diagnostic: not found for this
run.** Grepping both full transcript files for `cpu.stat`, `nr_throttled`,
`throttled_usec`, and `kubectl logs` finds: `nr_throttled` and
`throttled_usec` do not appear anywhere in either transcript; `kubectl logs`
was never invoked in either transcript; `cpu.stat` appears exactly once, in
the fork subagent's `Read` of the paper's `main.tex` (13:47:31.530Z, offset
555-594 of that file), which is a quote of *already-written paper prose about
a different, earlier benchmark* ("Bench-05"): "We re-verified this live: the
pod's cgroup `cpu.stat` shows `nr_throttled` and `throttled_usec` both jump
from zero during a concurrency-2 run of this exact query...". That text was
read for context while drafting the new paper section on this 2026-09-02 run;
it was not re-run or re-verified live during this run. The attribution of
Rustrino's conc=2 failure to "the same CPU-throttling signature as Bench-05"
(README, commit `436a438`) is therefore an inference by analogy to that
separate, earlier benchmark's own (separately documented) live verification —
not a fresh cgroup CPU-throttling measurement taken during this run.

## Reconciliation

**Why the committed CSV says `restarts=0, crashed=False` for Trino at
concurrency 2.** `membudget-bench.py`'s per-step logic (`main()`) is: run the
step's load for `--step-seconds`, then take one `rss_after` sample and one
`pod_restart_count()` sample via `kubectl`, then move to the next step or
stop. For the conc=2 step, that end-of-step probe read `restarts=0` and wrote
`crashed=False` to the CSV, at essentially the same moment the pod was
actually restarting: the independent watcher (b) still saw `restartCount=0`
as late as 13:57:09.548Z (VmRSS 2,080,572 kB), and did not see it flip to `1`
until its *next* poll, 20 seconds later at 13:57:29.725Z (VmRSS 89,136 kB) —
its poll interval is `sleep 20`. The harness's own single probe evidently fell
inside that same ~20s window, before the Kubernetes API server's
`containerStatuses[0].restartCount` had updated. That is a probe-timing
artifact of the harness, not evidence that Trino did not restart.

**What is established:**
* The container restarted once, `0 -> 1`, corroborated three independent ways:
  the watcher's own poll transition at 13:57:29.725Z; the harness's own ramp
  (c), which independently shows conc=2 fully failing (`err=2`, `rate=1.000`,
  `RemoteDisconnected`) at 13:57:30.391Z; and a manual `kubectl get
  pod`/`describe pod` at 13:57:57.697Z (d) showing `RESTARTS 1 (30s ago)` and
  kubelet events `Pulled`/`Created`/`Started` each "30s (x2 over 15m)" — i.e.
  the container was created a second time, about 30s before that check.
* VmRSS was 2,080,572 kB at the last watcher poll before the restart
  (13:57:09.548Z) — 99.2% of the 2 GiB (2,097,152 kB) cgroup limit, by simple
  division — and 89,136 kB at the first poll after (13:57:29.725Z), consistent
  with a freshly (re)started container.
* Trino's conc=1 step completed (1/1 ok), with a post-step RSS sample of
  1,832.2 MiB (CSV `rss_peak_mb`; `rss_before_mb` for that same step was
  1,654.8 MiB).
* Rustrino did not crash or restart at either concurrency level tested (1 or
  2) under this budget; its conc=2 failure mode was a 97.2% request error
  rate (`IncompleteRead`), not a pod restart.

**What is NOT established:**
* The restart's termination reason or exit code. Neither transcript captures
  whether the container exited via the JVM's own `-XX:+ExitOnOutOfMemoryError`
  (configured in `k8s/trino-membudget-2gi.yaml`'s `jvm.config`) or a kernel
  cgroup OOM kill, or something else (e.g. a liveness-probe restart). No JVM
  log was captured — `kubectl logs` was never run against the pod in this
  session (confirmed by grep above).
* Whether Trino's conc=1 completion involved spilling to disk. No JVM log
  evidence of spilling exists, and the throwaway manifest does not configure
  query spill: `k8s/trino-membudget-2gi.yaml`'s `config.properties` sets only
  `query.max-memory`/`query.max-memory-per-node`, with no `spill-enabled` or
  `spiller-spill-path`; its `exchange-manager.properties` block configures the
  *filesystem exchange manager*, a different feature (fault-tolerant task/query
  retry spooling) that is not engaged here because no `retry-policy` is set
  (Trino's default is `NONE`). "Survived by spilling" is therefore unverified.
* A precise wall-clock time for the harness's own conc=1/conc=2 steps.
  `membudget-bench.py`'s CSV fieldnames (`budget,engine,concurrency,ok,err,
  error_rate,rss_before_mb,rss_peak_mb,restarts,crashed,top_err`) include no
  timing field, and the harness's own printed output (c) reports no duration
  either. The "270 s" figure is only ever the separate sanity run in (a),
  against the same pod with the same query, run before the harness ramp
  started — not a harness measurement.
