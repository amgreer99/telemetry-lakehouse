"""Demo D5: deployment effort, from a clean host to the first passing `testbed check`.   SYNTHETIC DATA ONLY.

    python testbed/d5/d5.py run --stack greptimedb --profile cloud [--upgrade] [--keep]
    python testbed/d5/d5.py summary

A clean host is a fresh Ubuntu 24.04 container with systemd as PID 1 (host/Dockerfile): what a new cloud VM or a
Linux laptop has before anything is installed. /srv is its own volume (the data disk a VM would have), and so are
/var/lib/docker and /var/lib/containerd (Docker inside a container needs them off the overlay root). Each stack is a directory under stacks/ with

  stack.toml   adapter and its kwargs for the check, the probe that says "up", and notes
  deploy.sh    the operator's runbook, split into steps by `## step: <label>` lines. Each step is what a person
               would type or paste; the harness runs each one with `bash -eo pipefail` on the host and times it
  upgrade.sh   the same, for one version upgrade (optional)
  files/       config files the operator writes (copied to /root/d5 on the host; their lines are counted)

What the harness does, and what it does not count as deployment work:
  * not counted: starting the host, trusting the session's egress CA (and, through a stack's harness_setup.sh,
    teaching image builds and pip on the host to trust it), copying the testbed dataset to
    /srv/testbed-data (the data "arrives"), the testbed client (it runs on the controller, inside the host's
    network namespace through nsenter, so it sees the stack on localhost like a client on that host).
  * counted: every step in deploy.sh, wall time from the first step to `ready`, then to the first check.
  * measured after the check and `--idle-s` of rest: processes, summed RSS, the host container's memory,
    systemd services, containers, listening ports, bytes downloaded, bytes on disk.
  * --upgrade: runs upgrade.sh while a probe polls `ready` twice a second (downtime = longest failing stretch),
    then runs the check again against the data loaded before the upgrade.
"""
import argparse
import json
import os
import re
import statistics
import subprocess
import sys
import threading
import time
import tomllib

HERE = os.path.dirname(os.path.abspath(__file__))
IMAGE = "d5-clean-host:24.04"
CA = "/root/.ccr/ca-bundle.crt"          # this session's egress CA; a real host would not need it
PROFILES = {
    "cloud": [],                                            # the whole box: 4 vCPU, 15.7 GB
    "laptop": ["--cpus", "2", "--memory", "8g", "--memory-swap", "8g"],   # a small laptop-sized Linux host
}
PY = os.environ.get("D5_PYTHON", "/home/user/venv-ctl/bin/python")
DATA = os.environ.get("D5_DATA", "/home/user/data/tiny-s0")


def sh(cmd, check=True, **kw):
    return subprocess.run(cmd, shell=isinstance(cmd, str), check=check, capture_output=True, text=True, **kw)


def hx(host, script, check=False, timeout=3600):
    """Run a bash script on the host as root, in /root/d5."""
    return subprocess.run(["docker", "exec", host, "bash", "-eo", "pipefail", "-c", "[ -f /root/d5-env/env ] && . /root/d5-env/env\ncd /root/d5 2>/dev/null || cd /root\n" + script],
                          capture_output=True, text=True, check=check, timeout=timeout)


def blocks(path):
    """`## step: label` / `## ready` / `## probe` sections of a runbook."""
    out, cur = [], None
    for line in open(path):
        m = re.match(r"^## (step|ready|probe)\s*:?\s*(.*)$", line.rstrip())
        if m:
            cur = dict(kind=m.group(1), label=m.group(2).strip(), lines=[])
            out.append(cur)
        elif cur is not None:
            cur["lines"].append(line.rstrip("\n"))
    for b in out:
        b["script"] = "\n".join(b["lines"]).strip() + "\n"
        n, cont = 0, False
        for x in b["lines"]:
            if x.strip() and not x.strip().startswith("#") and not cont and "# d5:evidence" not in x:
                n += 1                       # one command; a backslash continuation is part of it
            cont = x.rstrip().endswith("\\")
        b["commands"] = n
    return out


def snapshot(host):
    """Processes, RSS, services, containers, ports, bytes in and on disk, as seen inside the host."""
    s = hx(host, r"""
ps -eo pid=,rss=,comm= | grep -v -E ' (ps|bash|grep|awk|sleep|sort|wc)$' || true
echo '@@units'; systemctl list-units --type=service --state=running --no-legend --plain | awk '{print $1}'
echo '@@containers'; (command -v docker >/dev/null && docker ps --format '{{.Names}}') || true
echo '@@ports'; ss -ltnH | awk '{print $4}' | sort -u
echo '@@rx'; cat /sys/class/net/eth0/statistics/rx_bytes
echo '@@mem'; awk '/^total_(rss|shmem) /{s+=$2} END {print s}' /sys/fs/cgroup/memory/memory.stat 2>/dev/null || echo 0
echo '@@disk'; du -s --one-file-system -B1 / /var/lib/docker /var/lib/containerd 2>/dev/null | awk '{s+=$1} END {print s}'
""").stdout
    sec, cur = {}, "ps"
    for line in s.splitlines():
        if line.startswith("@@"):
            cur = line[2:]
            continue
        sec.setdefault(cur, []).append(line.strip())
    procs = {}
    for line in sec.get("ps", []):
        p = line.split(None, 2)
        if len(p) == 3:
            procs[int(p[0])] = (int(p[1]), p[2])
    mem = int((sec.get("mem") or ["0"])[0] or 0)   # anonymous memory of the host's cgroup (cgroup v1 here)
    return dict(procs=procs, units=set(sec.get("units", [])), containers=set(sec.get("containers", [])),
                ports=set(sec.get("ports", [])), rx=int((sec.get("rx") or ["0"])[0]),
                disk=int((sec.get("disk") or ["0"])[0] or 0), mem=mem)


def _bytes(s):
    m = re.match(r"([\d.]+)\s*([KMGT]?i?B)", s)
    if not m:
        return None
    f = {"B": 1, "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3, "TiB": 1024 ** 4, "kB": 1e3, "MB": 1e6, "GB": 1e9}
    return int(float(m.group(1)) * f.get(m.group(2), 1))


def footprint(host, base, samples=3, gap=5):
    rss, mem, last = [], [], None
    for i in range(samples):
        last = snapshot(host)
        new = {p: v for p, v in last["procs"].items() if p not in base["procs"]}
        rss.append(sum(v[0] for v in new.values()) * 1024)
        mem.append((last["mem"] or 0) - (base["mem"] or 0))
        if i < samples - 1:
            time.sleep(gap)
    new = {p: v for p, v in last["procs"].items() if p not in base["procs"]}
    top = sorted(new.values(), reverse=True)[:12]
    return dict(processes=len(new), rss_bytes=int(statistics.median(rss)), host_mem_bytes=int(statistics.median(mem)),
                top_processes=[dict(comm=c, rss_mb=round(r / 1024, 1)) for r, c in top],
                services=sorted(last["units"] - base["units"]), containers=sorted(last["containers"]),
                ports=sorted(last["ports"] - base["ports"]),
                downloaded_bytes=last["rx"] - base["rx"], disk_bytes=last["disk"] - base["disk"])


def start_host(name, profile):
    sh(f"docker rm -f {name}", check=False)
    sh(["docker", "run", "-d", "--name", name, "--hostname", name, "--privileged", "--tmpfs", "/run",
        "--tmpfs", "/run/lock", "-v", "/srv", "-v", "/var/lib/docker", "-v", "/var/lib/containerd",
        "-v", f"{CA}:/usr/local/share/ca-certificates/d5-egress.crt:ro", *PROFILES[profile], IMAGE])
    for _ in range(60):
        st = hx(name, "systemctl is-system-running || true").stdout.strip()
        if st in ("running", "degraded"):
            break
        time.sleep(1)
    hx(name, "update-ca-certificates >/dev/null 2>&1; mkdir -p /root/d5 /srv/testbed-data", check=True)
    sh(["docker", "cp", DATA, f"{name}:/srv/testbed-data/"])
    return int(sh(["docker", "inspect", "-f", "{{.State.Pid}}", name]).stdout.strip())


def run_steps(host, steps, log):
    out = []
    for b in steps:
        if b["kind"] != "step":
            continue
        t = time.time()
        r = hx(host, b["script"])
        el = time.time() - t
        log.write(f"\n### step: {b['label']} ({el:.1f}s, exit {r.returncode})\n{r.stdout[-4000:]}\n{r.stderr[-4000:]}\n")
        log.flush()
        out.append(dict(label=b["label"], seconds=round(el, 1), commands=b["commands"], exit=r.returncode))
        print(f"  step {b['label']}: {el:.1f}s exit {r.returncode}", flush=True)
        if r.returncode:
            raise RuntimeError(f"step failed: {b['label']}: {r.stderr[-800:]}")
    return out


def wait_ready(host, steps, timeout=900):
    rd = [b for b in steps if b["kind"] == "ready"]
    if not rd:
        return 0.0
    t = time.time()
    while time.time() - t < timeout:
        if hx(host, rd[0]["script"], timeout=60).returncode == 0:
            return round(time.time() - t, 1)
        time.sleep(1)
    raise RuntimeError("not ready")


def check(pid, cfg, outdir, log):
    a = cfg.get("check", {})
    if not a.get("adapter"):
        return None
    env = dict(os.environ, **{k: str(v) for k, v in a.get("env", {}).items()})
    env["PYTHONPATH"] = ":".join(filter(None, [a.get("pythonpath", ""), env.get("PYTHONPATH", "")]))
    cmd = ["nsenter", f"--net=/proc/{pid}/ns/net", PY, os.path.join(HERE, "d5_check.py"), "--adapter", a["adapter"],
           "--kwargs", json.dumps(a.get("kwargs", {})), "--data", DATA, "--out", outdir]
    t = time.time()
    r = subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=3600)
    log.write(f"\n### check ({time.time() - t:.1f}s, exit {r.returncode})\n{r.stdout[-3000:]}\n{r.stderr[-6000:]}\n")
    log.flush()
    try:
        res = json.loads(r.stdout.strip().splitlines()[-1])
    except Exception:
        res = dict(error=r.stderr[-1500:], passed=[], failed=["all"])
    res["wall_s"] = round(time.time() - t, 1)
    return res


def probe_loop(host, script, stop, rec):
    while not stop.is_set():
        t = time.time()
        ok = hx(host, script, timeout=30).returncode == 0
        rec.append((t, ok))
        time.sleep(max(0, 0.5 - (time.time() - t)))


def downtime(rec):
    worst, start = 0.0, None
    for t, ok in rec:
        if not ok and start is None:
            start = t
        if ok and start is not None:
            worst, start = max(worst, t - start), None
    if start is not None:
        worst = max(worst, rec[-1][0] - start)
    return round(worst, 1)


def config_lines(sdir):
    n, files = 0, []
    fd = os.path.join(sdir, "files")
    for root, _, fs in os.walk(fd):
        for f in fs:
            p = os.path.join(root, f)
            k = sum(1 for x in open(p, errors="ignore") if x.strip() and not x.strip().startswith(("#", "//", ";")))
            files.append(dict(file=os.path.relpath(p, fd), lines=k))
            n += k
    return n, files


def cmd_run(a):
    sdir = os.path.join(HERE, "stacks", a.stack)
    cfg = tomllib.load(open(os.path.join(sdir, "stack.toml"), "rb"))
    host = f"d5-{a.stack}-{a.profile}"
    tag = time.strftime("%Y%m%dT%H%M%S")
    rdir = os.path.join(HERE, "results", f"{a.stack}-{a.profile}-{tag}")
    os.makedirs(rdir, exist_ok=True)
    log = open(os.path.join(rdir, "log.txt"), "w")
    print(f"D5 {a.stack} on {a.profile}: host {host}", flush=True)
    pid = start_host(host, a.profile)
    if os.path.isdir(os.path.join(sdir, "files")):
        sh(f"docker cp {os.path.join(sdir, 'files')}/. {host}:/root/d5/")
    if os.path.exists(os.path.join(sdir, "prepare.sh")):     # release artifacts the operator would download
        stage = os.path.join("/tmp", f"d5-stage-{a.stack}")
        sh(f"rm -rf {stage} && mkdir -p {stage} && bash {os.path.join(sdir, 'prepare.sh')} {stage}")
        sh(f"docker cp {stage}/. {host}:/root/d5/")
    if os.path.exists(os.path.join(sdir, "harness_setup.sh")):   # this session's network only; not counted
        sh(f"docker cp {os.path.join(sdir, 'harness_setup.sh')} {host}:/root/harness_setup.sh")
        hx(host, "bash /root/harness_setup.sh", check=True)
    base = snapshot(host)
    steps = blocks(os.path.join(sdir, "deploy.sh"))
    res = dict(stack=a.stack, profile=a.profile, at=tag, name=cfg["stack"].get("name", a.stack),
               kind=cfg["stack"].get("kind"), versions=cfg["stack"].get("versions", {}),
               notes=cfg["stack"].get("notes", ""))
    res["config_lines"], res["config_files"] = config_lines(sdir)
    res["steps"], res["operator_commands"] = None, sum(b["commands"] for b in steps if b["kind"] == "step")
    t0 = time.time()
    try:
        res["steps"] = run_steps(host, steps, log)
        res["deploy_s"] = round(time.time() - t0, 1)
        res["ready_wait_s"] = wait_ready(host, steps)
        res["to_ready_s"] = round(time.time() - t0, 1)
        res["check"] = check(pid, cfg, os.path.join(rdir, "check"), log)
        res["to_first_check_s"] = round(time.time() - t0, 1)
        time.sleep(a.idle_s)
        res["idle"] = footprint(host, base)
        if a.upgrade and os.path.exists(os.path.join(sdir, "upgrade.sh")):
            up = blocks(os.path.join(sdir, "upgrade.sh"))
            probe = [b for b in steps if b["kind"] in ("probe", "ready")][-1]["script"]
            rec, stop = [], threading.Event()
            th = threading.Thread(target=probe_loop, args=(host, probe, stop, rec), daemon=True)
            th.start()
            t1 = time.time()
            u = dict(steps=run_steps(host, up, log))
            u["upgrade_s"] = round(time.time() - t1, 1)
            u["ready_wait_s"] = wait_ready(host, up or steps) if any(b["kind"] == "ready" for b in up) else wait_ready(host, steps)
            time.sleep(3)
            stop.set()
            th.join()
            u["downtime_s"] = downtime(rec)
            u["operator_commands"] = sum(b["commands"] for b in up if b["kind"] == "step")
            u["check"] = check(pid, cfg, os.path.join(rdir, "check-after-upgrade"), log)
            res["upgrade"] = u
    except Exception as e:
        res["error"] = str(e)[:2000]
        print("ERROR", e, flush=True)
    json.dump(res, open(os.path.join(rdir, "result.json"), "w"), indent=2, default=str)
    print(json.dumps({k: res.get(k) for k in ("deploy_s", "to_ready_s", "to_first_check_s", "error")}), flush=True)
    if res.get("check"):
        print("check passed:", len(res["check"].get("passed", [])), "failed:", res["check"].get("failed"), flush=True)
    if not a.keep:
        sh(f"docker rm -f {host}", check=False)
    return 0 if not res.get("error") else 1


def main():
    p = argparse.ArgumentParser()
    sp = p.add_subparsers(dest="cmd", required=True)
    r = sp.add_parser("run")
    r.add_argument("--stack", required=True)
    r.add_argument("--profile", default="cloud", choices=list(PROFILES))
    r.add_argument("--upgrade", action="store_true")
    r.add_argument("--keep", action="store_true")
    r.add_argument("--idle-s", type=int, default=60)
    a = p.parse_args()
    return cmd_run(a)


if __name__ == "__main__":
    sys.exit(main())
