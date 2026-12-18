# Deployment effort (demo D5)

**Synthetic data only.** No number here comes from real telemetry, the real Kafka VM, real S3, the lab link or a
real ops host.

The question, from the wiki's demo list: how easy is deployment, locally and in the cloud, for our stack and for
the single-product alternatives? Measured as steps, moving parts, idle footprint, one minor upgrade, and the time
from a clean host to the first passing `testbed check`.

## What was run, and on what

| | |
|---|---|
| Clean host | A fresh **Ubuntu 24.04** container with systemd as PID 1 ([testbed/d5/host/Dockerfile](../testbed/d5/host/Dockerfile)): python3, curl, CA certificates, sudo, git, nothing of any stack. A new one for every run. `/srv`, `/var/lib/docker` and `/var/lib/containerd` are their own volumes (a VM's data disk; Docker inside a container needs them off the overlay root) |
| Box | One cloud container, **4 vCPU, 15.7 GB RAM**, cgroup v1, Docker 29.9 outside; one clean host at a time |
| Data | lakehouse-testbed, model 1.1.0, tier `tiny`, seed 0: 2,754,000 rows, telemetry `content_sha256` `addd090b…9884` |
| Check | All ten workload queries through each stack's testbed adapter, compared with the answer key ([d5_check.py](../testbed/d5/d5_check.py)). The client runs on the controller inside the host's network namespace, so it sees the stack on localhost like a client on that host |
| Driver | [testbed/d5/d5.py](../testbed/d5/d5.py). Each stack is a directory under [testbed/d5/stacks/](../testbed/d5/stacks/): `deploy.sh` and `upgrade.sh` are the operator's runbook, one `## step` per thing a person would do; the harness runs and times each step, waits for `ready`, runs the check, rests 60 s, then measures. `--upgrade` runs `upgrade.sh` while a probe polls the service twice a second |
| Not counted | Starting the host, trusting this session's egress CA (and, for our stack, teaching image builds and pip on the host to trust it: `harness_setup.sh`), copying the dataset in, the testbed client |
| Raw results | [testbed/d5/results/](../testbed/d5/results/) (`result.json` and the full step log per run); `python testbed/d5/summarize.py` prints the tables below |

The laptop half ran on a MacBook (Apple Silicon, macOS), partly; see [Laptop](#laptop-macbook).

### The stacks

| Stack | How it is deployed | What is in it |
|---|---|---|
| **ours-ansible** | [deploy/ansible/site.yml](../deploy/ansible/site.yml), a seed of the `lake-deploy` repo [ADR 0020](https://github.com/amgreer99/lakehouse-wiki/blob/main/decisions/0020-deploy-systemd-ansible.md) describes, run on the host with a local connection | PostgreSQL 16 (catalog), Versity (S3), Kafka 4.1 KRaft (one process), Apache with Open MCT, `lake-init` (one-shot), `lakectl ingest`, live-edge, tile-service, lake-mcp, JupyterLab: 10 systemd units, every port on 127.0.0.1, `MemoryMax` on each, live path weighted 8192 |
| **ours-compose** | `./lake.sh d0-up` from this repository | The same set as containers (PostgreSQL 18 from Docker Hub), images built on the host |
| **arc** | Arc's own `.deb` from its GitHub release: one 132 MB binary, a systemd unit, `/etc/arc/arc.toml`; settings in a systemd drop-in | One process: ingest, Parquet storage, DuckDB queries |
| **greptimedb** | Docker, `greptime/greptimedb` standalone (the single-host path; Helm needs Kubernetes and was not run) | One process |
| **questdb** | Docker, `questdb/questdb` (new testbed adapter, `questdb`, all ten queries in QuestDB's dialect) | One process (JVM) |
| **kafka-kraft** | Apache tarball + Java from apt + one unit, as the playbook installs it | The broker alone; no testbed check (it holds no telemetry). Ready = topic created, one record produced and consumed back |

Like for like matters here: the three products are **one database process each**. Our stack is ten services: a
broker, a catalog, an object store, a front door with displays, a writer, a live edge, a tile service, an MCP server
and notebooks. The fair comparison for "ingest + storage + SQL" is Arc against our Kafka + `lakectl` + PostgreSQL +
Versity; the rest of our stack has no counterpart in the products.

## Results, cloud host

[measured] on the box above, 2026-12-17/18, one run each.

| Stack | Steps | Operator commands | Clean host to ready | **To first passing check** | Checks | Processes | RSS, MB | Anonymous memory, MB | Units / containers | Listening ports | Downloaded, MB | On disk, MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| arc | 4 | 5 | 3.1 s | **5.2 s** | 10/10 | 1 | 368 | 285 | 1 / 0 | 1 | 33 | 185 |
| questdb | 2 | 3 | 20.8 s | **23.5 s** | 10/10 | 6 | 915 | 597 | 2 / 1 | 3 | 270 | 1,817 |
| greptimedb | 2 | 3 | 21.8 s | **25.3 s** | 10/10 | 4 | 580 | 263 | 2 / 1 | 5 | 389 | 1,495 |
| kafka-kraft (component) | 5 | 9 | 32.5 s | n/a | n/a | 1 | 425 | 399 | 1 / 0 | 3 | 235 | 469 |
| ours-compose | 3 | 4 | 188.9 s | **192.4 s** | 10/10 | 39 | 1,590 | 830 | 2 / 9 | 7 | 1,249 | 7,419 |
| ours-ansible | 3 | 3 | 219.1 s | **222.3 s** | 10/10 | 19 | 1,291 | 791 | 10 / 0 | 10 | 884 | 4,170 |

Columns: *operator commands* are the commands in the runbook (a backslash continuation is one); *RSS* sums every
process the stack added, after 60 s idle, so shared pages count more than once; *anonymous memory* is the host
cgroup's `total_rss + total_shmem` and does not double-count; Docker's own `dockerd` + `containerd` (about 180 MB)
are inside the container rows. *Downloaded* is bytes received by the host, *on disk* the growth of `/`, `/srv` and
Docker's directories.

Where our stack's time goes [measured, step logs]: Ansible install 41 s, then the playbook 178 s, most of it the
virtualenv (the same 28 pinned packages as the image, including Dagster, dbt and JupyterLab) and Kafka's tarball;
Compose: Docker 21 s, then 167 s of image builds (the same pip install, plus Open MCT from npm) and pulls. Loading
the dataset and the ten queries took 3 s on every stack.

Where the memory goes in our stack, idle [measured, top processes]: Kafka's JVM 403 MB (it is also the largest single
process on the box; alone, from the tarball, 406–425 MB), `lakectl ingest` 185 MB, lake-mcp 169 MB, tile-service
157 MB, JupyterLab 87 MB, live-edge 51 MB, Versity 40 MB, PostgreSQL 30 MB. Arc idles at 351–368 MB, GreptimeDB
361 MB, QuestDB's JVM 686 MB.

## Results, one minor upgrade

Each upgrade starts from the deployed, loaded stack and ends with the same check against the data loaded before.

| Stack | Upgrade | Operator commands | Took | Longest probe outage | Checks after |
|---|---|---|---|---|---|
| arc | 26.09.3 → 26.09.4, vendor `.deb` | 3 | 1.9 s | 0.5 s | 10/10 |
| greptimedb | v1.3.1 → v1.3.2, pull + replace container | 3 | 5.2 s | 0.5 s | 10/10 |
| questdb | 10.1.0 → 10.2.0, pull + replace container | 3 | 4.1 s | 2.0 s | 10/10 |
| kafka-kraft | 4.1.0 → 4.1.1, unpack + switch link + restart | 2 | 9.2 s | 4.0 s | n/a |
| ours-ansible | Kafka 4.1.0 → 4.1.1: change one pin, run the playbook | 2 | 51.1 s | 3.5 s | **10/10** |
| ours-compose | Kafka 4.1.0 → 4.1.1: new release, `./lake.sh d0-up` | 2 | 27.8 s | 11.5 s | **9/10: Q08 fails** |

The probe is a TCP or HTTP check twice a second against the stack's front door and broker or database port; the
outage is the longest stretch of failed probes, so a resolution of about 0.5 s.

## Findings

1. **Deploying a single product takes seconds; deploying our stack takes minutes, and that is the price of ten
   services.** Arc went from a clean host to ten passing queries in 5 s, the two containers in 24–25 s, our stack in
   3.2–3.7 min [measured]. Nearly all of ours is installing Python packages and building images; it is paid once per
   host or release, not per start. The fair "ingest + storage + SQL" comparison is Arc (1 process, 285 MB anonymous
   memory) against Kafka + `lakectl` + PostgreSQL + Versity (4 processes, about 660 MB RSS) [measured, arithmetic from
   the top processes].
2. **Kafka is the biggest single cost in our footprint.** 403–425 MB RSS idle, a JVM, 235 MB to download [measured].
   On ops it is the existing Kafka VM, not ours to run ([ADR 0007](https://github.com/amgreer99/lakehouse-wiki/blob/main/decisions/0007-ingest-kafka-plus-files.md)); on a laptop or demo VM it is the
   first thing to trim (D9 compares lighter brokers).
3. **The Ansible path is the cleaner one to upgrade.** A Kafka bump is one pin and one playbook run; the playbook
   restarted Kafka and the lake units and nothing else, outage 3.5 s, all ten checks still pass [measured]. Compose
   recreated **all nine containers**, including the one-shot `init`, for the same bump (outage 11.5 s) [measured,
   step log].
4. **Bug: re-running `lakectl init` overwrites the contact plan.** Because Compose re-ran `init`, `lakectl init`
   deleted `ref.passes` and wrote the simulator's plan again, replacing the testbed's: Q08 then returned 20 passes
   where 1 is expected [measured]. In production terms, anything that re-runs init (a re-deploy, a recreated
   container, a systemd unit restarted through a `Requires=` chain) replaces a contact plan some other source loaded.
   Not changed here, because who owns the contact plan is a design choice tied to the front-door contract
   ([ADR 0021](https://github.com/amgreer99/lakehouse-wiki/blob/main/decisions/0021-front-door-connector-contract.md)); the simplest fix is for init to write the simulator's plan only when it also loaded the
   simulator's dictionary [inference]. The playbook avoids it by using `Wants=`, not `Requires=`, so a Kafka restart
   does not restart `lake-init`.
5. **Arc's package upgrade leaves Arc stopped, disabled and with its config replaced.** The `.deb`'s `prerm` runs
   `systemctl stop` and `systemctl disable`, `postinst` does not start it again, and `/etc/arc/arc.toml` is not
   declared a conffile, so the upgrade overwrote it: after `apt-get install` of 26.09.4 the unit was `disabled` and
   `inactive` and a marker line added to `arc.toml` at install was gone [measured, step log]. Shipped defaults include
   `auth.enabled = true`, `telemetry.enabled = true` and port 8000 [doc, the package's `arc.toml`]. Keep Arc settings in a
   systemd drop-in (as here) and re-enable the unit after every upgrade.
6. **Listening on every interface by default.** lake-mcp bound `0.0.0.0:8000` when run as a systemd unit (Compose had
   hidden this by publishing on 127.0.0.1 only). Fixed: `LAKE_MCP_HOST`, set to 127.0.0.1 in the playbook [measured
   before and after]. Kafka from the Apache tarball also listens on one random port on all interfaces besides 9092 and
   9093; turning off its default JMX options did not close it, and the cause was not found [measured].
7. **Vendor telemetry is on by default** in Arc (`telemetry.enabled = true` in the shipped config), GreptimeDB and
   QuestDB; all three were turned off here (`ARC_TELEMETRY_ENABLED=false`, `GREPTIMEDB_STANDALONE__ENABLE_TELEMETRY=false`,
   `QDB_TELEMETRY_ENABLED=false`) [doc]. Arc's log confirmed it was off [measured, a separate run of the same binary]; for the other two the setting was
   applied but outbound calls were not checked.
8. **Moving parts.** Ours: 10 units or 9 containers + Docker, 7–10 listening ports, about 310 lines of deployment code
   the team maintains either way (playbook + templates + pins: 312 non-comment lines; Compose file + Dockerfiles +
   Apache config + `lake.sh` + catalog SQL: 309) [measured, line count]. Arc: 1 unit, 1 port, a 4-line drop-in. The
   containers: Docker + 1 container, 3–5 ports, no files.

## Laptop (MacBook)

Run on the person's MacBook through a remote session, 2026-12-18: macOS 27.0.1, Apple M1 Pro (10 cores), 16 GB RAM;
Docker Desktop 4.24.2 with its qemu VM (8 CPUs, 11.7 GiB), Engine 24.0.6, Compose v2.22; no Java. Docker was already
installed, so no install time is included; every image pull was cold. **Partial run:** the testbed client could not be
installed (lakehouse-testbed is private and the Mac has no GitHub login), so no check ran and the milestone is
**time to ready**, not time to a passing check; the containers had an empty data directory.

| Stack | Runtime | Operator commands | Steps, s | Clean (Docker present) to ready | Idle memory | Upgrade | Upgrade outage |
|---|---|---|---|---|---|---|---|
| arc | native `arc-darwin-arm64` (116 MB), no Docker | 3 | download 21.0, start 0.0 | **22.9 s** | 45 MB RSS (no data) | 24.4 s, almost all download | 1.6 s |
| questdb | Docker Desktop | 2 | pull 37.4, run 2.0 | **48.4 s** | 557 MB (container) | 66.4 s | **21.7 s** (18.5 s of it the new container starting) |
| greptimedb | Docker Desktop | 2 | pull 77.3, run 3.6 | **82.2 s** | 46 MB (container, no data) | 75.3 s | 3.1 s |
| ours-compose | | | | not run | | | |
| ours-ansible | | | | not applicable: macOS has no systemd | | | |
| kafka-kraft | | | | not run: no Java on the Mac | | | |

[measured, one run each; outage from polling the ready URL every 0.2 s]. Our Compose stack did not run because the
person's own copy of it was already up and held ports 8080, 5433, 7070, 8000, 8888 and 29092; the session did not stop
it. The Docker VM's own RSS on macOS (3.0–3.5 GB, swinging by about 1 GB as qemu reclaims memory) was larger than any
container's and too noisy to attribute.

What the laptop adds to the cloud results:

- **On a laptop the cost is the download, not the steps.** Pulls took 37–77 s on the Mac against 4–5 s on the cloud
  box; the operator commands are the same [measured].
- **The systemd + Ansible path does not exist on a Mac.** A laptop runs our stack through Compose (or native
  processes by hand); every image used here also exists for arm64 [doc, registry manifests].
- **Arc runs natively on macOS, but do not name the binary `arc`.** Started from its working directory with the binary
  named `arc`, Arc read the binary itself as its config file and exited (`Failed to load config: ... toml: invalid
  character at start of key`); renamed `arc-server` it started [measured]. The Linux package avoids this
  (`/usr/bin/arc`, working directory `/var/lib/arc`). Gatekeeper did not block the downloaded binary.

Still open for the laptop: the ten checks on each stack, and our Compose stack from a clean state. Both need the Mac to
reach lakehouse-testbed, and the second needs the person's running stack stopped for the run.

## What this does not show

- One run per stack, on one box, through this session's network; download times depend on the mirror and the day
  (one GreptimeDB run hit Docker Hub's anonymous pull limit and was repeated).
- No TLS, SSO or real secrets on any stack; Arc ran with auth off. Each would add steps on every stack.
- GreptimeDB and Arc by Helm on Kubernetes were not run: that path needs a cluster first, which is not "one VM".
- Ops is not one host: the Kafka VM, the Apache front end and the C2 host already exist there, so the ops playbook is
  smaller than this one-host demo, and the SA review steps of [deployment.md](https://github.com/amgreer99/lakehouse-wiki/blob/main/architecture/deployment.md) are people, not commands.

## Reproduce

```bash
docker build -t d5-clean-host:24.04 testbed/d5/host
python -m venv ~/venv-ctl && ~/venv-ctl/bin/pip install -e '../lakehouse-testbed[dev]' duckdb==2.0.0 \
    duckdb-extension-ducklake==2.0.0 duckdb-extension-httpfs==2.0.0 duckdb-extension-postgres-scanner==2.0.0 \
    confluent-kafka==2.16.2 boto3 pyarrow msgpack           # and INSTALL the extensions as images/python/Dockerfile does
testbed generate --tier tiny --out ~/data/tiny-s0
D5_PYTHON=~/venv-ctl/bin/python D5_DATA=~/data/tiny-s0 testbed/d5/run_all.sh     # every stack, with its upgrade
python testbed/d5/summarize.py
```

The harness needs root (it uses `nsenter`) and Docker that can run privileged containers.
