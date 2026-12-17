-- Synthetic relational data for the Rustrino reproduction stack.
-- Generic network-observability shapes; NO production data or internal names.
CREATE TABLE IF NOT EXISTS sites (
  site_id    INT PRIMARY KEY,
  site_name  TEXT NOT NULL,
  region     TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS devices (
  device_id INT PRIMARY KEY,
  site_id   INT REFERENCES sites(site_id),
  hostname  TEXT NOT NULL,
  role      TEXT NOT NULL,
  status    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
  event_id  BIGSERIAL PRIMARY KEY,
  device_id INT,
  ts        TIMESTAMPTZ NOT NULL,
  severity  TEXT NOT NULL,
  message   TEXT NOT NULL
);

INSERT INTO sites (site_id, site_name, region) VALUES
  (1,'site-alpha','north'), (2,'site-bravo','south'),
  (3,'site-charlie','east'), (4,'site-delta','west')
ON CONFLICT DO NOTHING;

INSERT INTO devices (device_id, site_id, hostname, role, status)
SELECT g,
       ((g-1) % 4) + 1,
       'dev-' || lpad(g::text, 4, '0'),
       (ARRAY['edge','core','access'])[1 + ((g-1) % 3)],
       (ARRAY['up','up','up','degraded','down'])[1 + ((g-1) % 5)]
FROM generate_series(1, 200) AS g
ON CONFLICT DO NOTHING;

INSERT INTO events (device_id, ts, severity, message)
SELECT 1 + ((g-1) % 200),
       now() - ((g || ' minutes')::interval),
       (ARRAY['info','info','warn','error'])[1 + ((g-1) % 4)],
       'synthetic event ' || g
FROM generate_series(1, 5000) AS g;
