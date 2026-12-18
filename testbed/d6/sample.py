"""Sample CPU and memory of the D6 containers every few seconds into a JSONL file.   SYNTHETIC DATA ONLY.

    python testbed/d6/sample.py --out results/d6/resources.jsonl --every 5 &

Reads the host's cgroup v1 counters (CPU seconds, memory now and peak); summarise.py takes differences."""
import argparse
import json
import subprocess
import time


def cgroup(cid):
    """CPU seconds, current and peak MB from the host's cgroup v1 tree (several images here have no shell)."""
    try:
        cpu = int(open(f"/sys/fs/cgroup/cpuacct/docker/{cid}/cpuacct.usage").read()) / 1e9
        mem = int(open(f"/sys/fs/cgroup/memory/docker/{cid}/memory.usage_in_bytes").read()) / 1e6
        peak = int(open(f"/sys/fs/cgroup/memory/docker/{cid}/memory.max_usage_in_bytes").read()) / 1e6
        return cpu, mem, peak
    except OSError:
        return None, None, None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--every", type=float, default=5)
    a = ap.parse_args()
    with open(a.out, "a") as f:
        while True:
            t = time.time()
            r = subprocess.run(["docker", "ps", "--no-trunc", "--format", "{{.ID}} {{.Names}}"], capture_output=True, text=True)
            for line in r.stdout.splitlines():
                cid, n = line.split()
                if not (n.startswith("d6obs-") or "lakectl" in n or n.startswith("d1-w")):
                    continue
                cpu, mem, peak = cgroup(cid)
                f.write(json.dumps(dict(t=round(t, 1), name=n, cpu_s=cpu, mem_mb=mem, peak_mb=peak)) + "\n")
            f.flush()
            time.sleep(max(0.0, a.every - (time.time() - t)))


if __name__ == "__main__":
    main()
