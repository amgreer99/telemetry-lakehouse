#!/usr/bin/env bash
# NOT a deployment step. pip in the lake virtualenv must trust this session's egress CA; a real host needs nothing.
set -euo pipefail
mkdir -p /root/d5-env
echo 'export PIP_CERT=/etc/ssl/certs/ca-certificates.crt' > /root/d5-env/env
