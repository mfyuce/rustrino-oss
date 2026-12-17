#!/bin/sh
# Push synthetic gauge series to the Pushgateway; Prometheus scrapes them.
# No production metrics; all values are generated.
set -e
PGW="http://pushgateway:9091"

echo "waiting for pushgateway..."
i=0
until curl -sf "$PGW/-/ready" >/dev/null 2>&1 || curl -sf "$PGW/metrics" >/dev/null 2>&1; do
  i=$((i + 1)); [ "$i" -gt 30 ] && { echo "pushgateway not ready"; exit 1; }
  sleep 2
done

for role in edge core access; do
  up=42; lat=88
  [ "$role" = core ] && { up=30; lat=120; }
  [ "$role" = access ] && { up=64; lat=55; }
  printf '# TYPE device_up gauge\ndevice_up %s\n# TYPE request_latency_ms gauge\nrequest_latency_ms %s\n' "$up" "$lat" \
    | curl -s -o /dev/null -w "push role=$role: %{http_code}\n" \
        --data-binary @- "$PGW/metrics/job/synthetic/role/$role"
done
echo "prometheus push done"
