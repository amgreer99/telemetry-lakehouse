"""Print the D5 tables from results/*/result.json (newest run per stack and profile).   SYNTHETIC DATA ONLY."""
import glob
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
runs = {}
for p in sorted(glob.glob(os.path.join(HERE, "results", "*", "result.json"))):
    r = json.load(open(p))
    runs[(r["stack"], r["profile"])] = r
MB = 1e6
print("| Stack | Profile | Steps | Operator commands | Clean host to ready | To first passing check | Checks | Processes | RSS MB | Anon mem MB | systemd units | Containers | Listening ports | Downloaded MB | Disk MB |")
print("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
for (s, prof), r in sorted(runs.items()):
    i, c = r.get("idle", {}), r.get("check") or {}
    chk = f"{len(c.get('passed', []))}/10" if c else "n/a"
    print(f"| {s} | {prof} | {len(r.get('steps') or [])} | {r.get('operator_commands')} | {r.get('to_ready_s')} s | "
          f"{r.get('to_first_check_s')} s | {chk} | {i.get('processes')} | {i.get('rss_bytes', 0) / MB:,.0f} | "
          f"{i.get('host_mem_bytes', 0) / MB:,.0f} | {len(i.get('services', []))} | {len(i.get('containers', []))} | "
          f"{len(i.get('ports', []))} | {i.get('downloaded_bytes', 0) / MB:,.0f} | {i.get('disk_bytes', 0) / MB:,.0f} |")
print()
print("| Stack | Upgrade | Steps | Operator commands | Upgrade s | Longest probe outage s | Checks after |")
print("|---|---|---|---|---|---|---|")
for (s, prof), r in sorted(runs.items()):
    u = r.get("upgrade") or {}
    if not u:
        continue
    c = u.get("check") or {}
    chk = f"{len(c.get('passed', []))}/10" if c else "n/a"
    print(f"| {s} | {r.get('versions', {})} | {len(u.get('steps', []))} | {u.get('operator_commands')} | "
          f"{u.get('upgrade_s')} | {u.get('downtime_s')} | {chk} |")
