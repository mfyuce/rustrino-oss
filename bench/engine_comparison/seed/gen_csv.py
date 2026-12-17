#!/usr/bin/env python3
"""Deterministic CSV seed for the rust-engine comparison (run from seed/'s parent).

devices.csv: 10k dimension rows; readings.csv: 1M fact rows (~30MB, gitignored).
Same modular scheme as the PG seed in seed/postgres/init.sql so the federation
join distributes evenly.
"""
import csv, os

os.makedirs('seed/csv', exist_ok=True)
regions = ['north', 'south', 'east', 'west', 'central']
roles = ['router', 'switch', 'firewall', 'ap']
with open('seed/csv/devices.csv', 'w', newline='') as f:
    w = csv.writer(f)
    w.writerow(['device_id', 'site_id', 'region', 'role'])
    for d in range(1, 10001):
        w.writerow([d, 1 + (d * 31) % 100, regions[(d * 17) % 5], roles[(d * 13) % 4]])

metrics = ['cpu', 'mem', 'rx_bps', 'tx_bps', 'temp']
with open('seed/csv/readings.csv', 'w', newline='') as f:
    w = csv.writer(f)
    w.writerow(['device_id', 'ts_epoch', 'metric', 'value'])
    for g in range(1, 1000001):
        w.writerow([1 + (g * 7919) % 10000, 1748600000 + (g % 2592000),
                    metrics[(g * 11) % 5], round((g % 5000) / 7.0, 3)])
print('seed/csv ready')
