# Minor upgrade 10.1.0 -> 10.2.0: pull first, then replace the container on the same data directory.
## step: pull the new image
docker pull -q questdb/questdb:10.2.0
## step: replace the container
docker rm -f questdb
docker run -d --name questdb --restart unless-stopped -p 127.0.0.1:9000:9000 -p 127.0.0.1:8812:8812 \
  -e QDB_TELEMETRY_ENABLED=false -e QDB_CAIRO_SQL_COPY_ROOT=/data \
  -v /srv/testbed-data:/data:ro -v /var/lib/questdb:/var/lib/questdb questdb/questdb:10.2.0
## ready
curl -sf -G 127.0.0.1:9000/exec --data-urlencode 'query=select 1' >/dev/null
