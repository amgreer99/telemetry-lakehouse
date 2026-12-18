# A new release that bumps Kafka 4.1.0 -> 4.1.1: unpack it over the old one (git pull), then the same d0-up,
# which recreates only the services whose definition changed.
## step: get the new release
tar -C /opt/lake -xzf lake-r2.tgz
## step: apply it
cd /opt/lake && ./lake.sh d0-up
docker compose -f /opt/lake/docker-compose.yml images kafka   # d5:evidence
## ready
curl -sf -o /dev/null 127.0.0.1:8080/ && timeout 3 bash -c '</dev/tcp/127.0.0.1/29092'
