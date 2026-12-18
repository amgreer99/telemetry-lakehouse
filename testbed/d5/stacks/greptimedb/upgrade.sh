# Minor upgrade v1.3.1 -> v1.3.2: pull first, then replace the container on the same data directory.
## step: pull the new image
docker pull -q greptime/greptimedb:v1.3.2
## step: replace the container
docker rm -f greptime
docker run -d --name greptime --restart unless-stopped --memory 10g --network host \
  -e GREPTIMEDB_STANDALONE__ENABLE_TELEMETRY=false -e GREPTIMEDB_STANDALONE__STORAGE__COPY_ROOT=/data -e GREPTIMEDB_STANDALONE__QUERY__MEMORY_POOL_SIZE=6GB \
  -v /srv/testbed-data:/data:ro -v /var/lib/greptimedb:/greptimedb_data greptime/greptimedb:v1.3.2 standalone start \
  --http-addr 127.0.0.1:4000 --rpc-bind-addr 127.0.0.1:4001 --mysql-addr 127.0.0.1:4002 --postgres-addr 127.0.0.1:4003
## ready
curl -sf 127.0.0.1:4000/health
