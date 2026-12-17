-- Second source: the CSV side of the engine_comparison workload loaded into its own database,
-- so both engines federate two catalogs with identical SQL (pg = events, data = devices/readings).
CREATE DATABASE filesdb;
\connect filesdb
CREATE TABLE devices (device_id INT PRIMARY KEY, site_id INT, region TEXT, role TEXT);
CREATE TABLE readings (device_id INT, ts_epoch BIGINT, metric TEXT, value DOUBLE PRECISION);
COPY devices FROM '/csv/devices.csv' CSV HEADER;
COPY readings FROM '/csv/readings.csv' CSV HEADER;
ANALYZE devices; ANALYZE readings;
