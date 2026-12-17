# Our stack with Docker Compose on a clean Ubuntu 24.04 host.   SYNTHETIC DATA ONLY.
## step: install Docker and Compose
apt-get update -q && apt-get install -y -q docker.io docker-compose-v2 docker-buildx
systemctl enable --now docker
## step: get the code
mkdir -p /opt/lake && tar -C /opt/lake -xzf lake-r1.tgz
## step: build and start (D0 service set, empty lake)
cd /opt/lake && ./lake.sh d0-up
## ready
curl -sf -o /dev/null 127.0.0.1:8080/ && docker compose -f /opt/lake/docker-compose.yml exec -T postgres pg_isready -q
## probe
curl -sf -o /dev/null 127.0.0.1:8080/ && timeout 3 bash -c '</dev/tcp/127.0.0.1/29092' && timeout 3 bash -c '</dev/tcp/127.0.0.1/5433'
