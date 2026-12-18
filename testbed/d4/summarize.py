"""Markdown tables from D4's runs.jsonl.   python testbed/d4/summarize.py testbed/results/2026-12-17-d4/runs.jsonl"""
import json
import sys

ORDER = ["synthetic", "yamcs", "fprime"]


def chk(c):
    return f"{c['passed']}/{c['of']}" if c else ""


def name(r):
    return r["run"].split("-", 1)[0]


def ordered(runs):
    sc = ["clean-paced", "replay-paced", "clean-asap"]
    return sorted(runs.values(), key=lambda r: (sc.index(r["scenario"]), ORDER.index(name(r)), r["run"]))


def main(path):
    runs = {}
    for line in open(path):
        r = json.loads(line)
        runs[r["run"]] = r
    print("| Run | Layouts match | Rows out (realtime) | Realtime check | After dump | Realtime + files | Files alone |")
    print("|---|---|---|---|---|---|---|")
    for r in ordered(runs):
        if True:
            c = name(r); s = r["run"][len(c) + 1:]
            print(f"| {c} {s} | {r['dictionary']['layouts_match']} | {r['connector']['rows_out']:,} of {r['rows_expected']:,} "
                  f"| {chk(r['check_realtime'])} | {chk(r.get('check_after_dump'))} | {chk(r.get('check_both'))} "
                  f"| {chk(r.get('check_files_alone'))} |")
    print()
    print("| Run | Samples/s through connector | Connector CPU s (µs/sample) | Connector peak MB | Front door CPU s | Front door peak MB | Added latency p50 / p99 / max ms |")
    print("|---|---|---|---|---|---|---|")
    for r in ordered(runs):
        if True:
            c = name(r); s = r["run"][len(c) + 1:]
            k = r["connector"]
            lat = r.get("latency")
            ls = f"{lat['p50_ms']:,} / {lat['p99_ms']:,} / {lat['max_ms']:,}" + ("" if lat["matched"] == lat["sent"] else f" ({lat['matched']:,} of {lat['sent']:,} frames)") if lat else ""
            us = k["cpu_s"] / k["samples_in"] * 1e6 if k.get("cpu_s") and k["samples_in"] else None
            fdp = r.get("frontdoor_proc") or {}
            print(f"| {c} {s} | {k['samples_per_s']:,.0f} | {k.get('cpu_s')} ({us:.1f}) | {k.get('peak_rss_mb')} | "
                  f"{fdp.get('cpu_s') if c != 'synthetic' else ''} | {fdp.get('peak_mb') if c != 'synthetic' else ''} | {ls} |")
    print()
    print("| Run | FD4 export rows | Export s | Rows/s (excl. rebuild) | Archive rebuild s | Landing s |")
    print("|---|---|---|---|---|---|")
    for r in ordered(runs):
        if True:
            c = name(r); s = r["run"][len(c) + 1:]
            e = r["export"]
            print(f"| {c} {s} | {e['rows']:,} | {e['seconds']} | {e['rows_per_s']:,} | {e['rebuild_s']} | {r['landing']['seconds']} |")


if __name__ == "__main__":
    main(sys.argv[1])
