# Our stack with systemd + Ansible on a clean Ubuntu 24.04 host.   SYNTHETIC DATA ONLY.
## step: install Ansible
apt-get update -q && apt-get install -y -q ansible-core
## step: get lake-deploy (playbook, pins, release)
cp -r lake-deploy /root/lake-deploy
## step: apply the playbook
cd /root/lake-deploy && ansible-playbook -c local -i localhost, site.yml
## ready
curl -sf -o /dev/null 127.0.0.1:8080/ && systemctl is-active -q lake-init lakectl-ingest live-edge tile-service postgresql versitygw kafka
## probe
curl -sf -o /dev/null 127.0.0.1:8080/ && timeout 3 bash -c '</dev/tcp/127.0.0.1/9092' && timeout 3 bash -c '</dev/tcp/127.0.0.1/5432'
