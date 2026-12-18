#!/usr/bin/env bash
# NOT a deployment step (not timed, not counted). This session's egress re-signs TLS with its own CA, so image
# builds on the host must trust it. A Compose override, picked up through COMPOSE_FILE, rebuilds both images from
# the repository's own Dockerfiles with two lines added after each FROM that downloads packages. A real host needs
# none of this.
set -euo pipefail
mkdir -p /root/d5-env /tmp/d5-df
cp /usr/local/share/ca-certificates/d5-egress.crt /root/d5-env/
tar -C /tmp/d5-df -xzf /root/d5/lake-r1.tgz ./images/python/Dockerfile ./images/apache/Dockerfile
cat > /root/d5-env/env <<'ENV'
export COMPOSE_FILE=docker-compose.yml:/root/d5-env/override.json
export PIP_CERT=/etc/ssl/certs/ca-certificates.crt
# Bake builds this override's per-service inline Dockerfiles as separate targets of one tag and fails
# ("image already exists"); the repository without the override builds fine with Bake. Classic builder here.
export COMPOSE_BAKE=false
ENV
python3 - <<'PY'
import json, re
CA = ("COPY --from=egress d5-egress.crt /usr/local/share/ca-certificates/d5-egress.crt\n"
      "RUN mkdir -p /etc/ssl/certs && cat /usr/local/share/ca-certificates/d5-egress.crt >> /etc/ssl/certs/ca-certificates.crt\n"
      "ENV PIP_CERT=/etc/ssl/certs/ca-certificates.crt NODE_EXTRA_CA_CERTS=/usr/local/share/ca-certificates/d5-egress.crt\n")
def patch(path, first_only):
    out, done = [], False
    for line in open(path):
        out.append(line)
        if line.startswith("FROM ") and not (first_only and done):
            out.append(CA); done = True
    return "".join(out)
py = patch("/tmp/d5-df/images/python/Dockerfile", True)
ap = patch("/tmp/d5-df/images/apache/Dockerfile", True)      # only the node stage downloads
lake = {"context": "images/python", "additional_contexts": {"egress": "/root/d5-env"}, "dockerfile_inline": py}
svcs = ["init", "c2-sim", "lakectl", "live-edge", "tile-service", "dagster", "jupyter", "marimo", "lake-mcp"]
o = {"services": {s: {"build": lake} for s in svcs}}
o["services"]["apache"] = {"build": {"context": "images/apache", "additional_contexts": {"egress": "/root/d5-env"},
                                     "dockerfile_inline": ap}}
json.dump(o, open("/root/d5-env/override.json", "w"), indent=1)
PY
