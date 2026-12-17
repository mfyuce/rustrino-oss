-- Synthetic PG side of the common-denominator federation workload.
-- 1M events, device_id 1..10000, severity skewed (info 85 / warn 10 / error 5).
CREATE TABLE events (
  event_id  BIGINT PRIMARY KEY,
  device_id INT NOT NULL,
  ts        TIMESTAMPTZ NOT NULL,
  severity  TEXT NOT NULL,
  value     DOUBLE PRECISION NOT NULL
);

INSERT INTO events (event_id, device_id, ts, severity, value)
SELECT g,
       (1 + (g::bigint * 7919) % 10000)::int,
       now() - ((g % 2592000) || ' seconds')::interval,
       CASE WHEN g % 100 < 85 THEN 'info'
            WHEN g % 100 < 95 THEN 'warn'
            ELSE 'error' END,
       (g % 1000) / 10.0
FROM generate_series(1, 1000000) g;

CREATE INDEX idx_events_severity ON events (severity);
ANALYZE events;
