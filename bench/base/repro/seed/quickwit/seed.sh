#!/bin/sh
# Create a synthetic Quickwit index and ingest synthetic log documents.
# No production data; all content is generated.
set -e
QW="http://quickwit:7280"

echo "waiting for quickwit..."
i=0
until curl -sf "$QW/api/v1/version" >/dev/null 2>&1; do
  i=$((i + 1)); [ "$i" -gt 60 ] && { echo "quickwit not ready"; exit 1; }
  sleep 2
done

echo "creating index 'logs' (ignore 400 if it already exists)..."
echo "create-index: $(curl -s -w ' [HTTP %{http_code}]' \
  -XPOST "$QW/api/v1/indexes" \
  -H 'content-type: application/yaml' \
  --data-binary @/seed/index-config.yaml)"

echo "building synthetic documents..."
: > /tmp/docs.ndjson
i=0
while [ "$i" -lt 500 ]; do
  ts=$((1767225600 + i * 600))          # 2026-01-01T00:00:00Z + i*10min
  case $((i % 4)) in 0|1) sev=info;; 2) sev=warn;; *) sev=error;; esac
  case $((i % 4)) in 0) site=site-alpha;; 1) site=site-bravo;; 2) site=site-charlie;; *) site=site-delta;; esac
  val=$(( (i * 7) % 100 ))
  echo "{\"timestamp\":$ts,\"severity\":\"$sev\",\"site\":\"$site\",\"message\":\"synthetic log entry $i\",\"value\":$val.0}" >> /tmp/docs.ndjson
  i=$((i + 1))
done

echo "ingesting 500 docs..."
curl -s -o /dev/null -w "ingest: %{http_code}\n" \
  -XPOST "$QW/api/v1/logs/ingest?commit=force" \
  --data-binary @/tmp/docs.ndjson
echo "quickwit seed done"
