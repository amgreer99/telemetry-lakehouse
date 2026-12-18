# QuestDB on a clean Ubuntu 24.04 host.   SYNTHETIC DATA ONLY.
## step: install Docker
apt-get update -q && apt-get install -y -q docker.io
systemctl enable --now docker
## step: start QuestDB
docker run -d --name questdb --restart unless-stopped -p 127.0.0.1:9000:9000 -p 127.0.0.1:8812:8812 \
  -e QDB_TELEMETRY_ENABLED=false -e QDB_CAIRO_SQL_COPY_ROOT=/data \
  -v /srv/testbed-data:/data:ro -v /var/lib/questdb:/var/lib/questdb questdb/questdb:10.1.0
## ready
curl -sf -G 127.0.0.1:9000/exec --data-urlencode 'query=select 1' >/dev/null
