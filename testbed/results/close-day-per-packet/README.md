# close-day packet by packet: before and after (SYNTHETIC DATA ONLY)

Two dense days (lakehouse-testbed `--tier dense-day --duration-s 172800`, seed 0, 421.2 M rows), D0 stack on one
4-vCPU, 15.7 GB host, `python testbed/d3/d3.py close --workers 1 --threads 4` on an empty lake, then
`reprocess` on the closed lake. `before-*` is lakectl at aedfb6d (whole day in memory), `after-*` is this change.

- `before-close-*.json`, `after-close-*.json`, `after-reprocess-*.json`: d3.py's results (`rss_peak_mb`, `wall_s`, `correct`).
- `compare.txt`: `compare.py` on the day x packet and rollup files downloaded from the store after each close.
