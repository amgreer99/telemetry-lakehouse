# Kafka 4.1.0 -> 4.1.1: change the pin and apply the playbook again (the operator's whole procedure).
## step: bump the pin
cd /root/lake-deploy && sed -i 's/^kafka_version: "4.1.0"/kafka_version: "4.1.1"/' group_vars/all/versions.yml
## step: apply the playbook
cd /root/lake-deploy && ansible-playbook -c local -i localhost, site.yml
readlink /opt/kafka   # d5:evidence
## ready
curl -sf -o /dev/null 127.0.0.1:8080/ && timeout 3 bash -c '</dev/tcp/127.0.0.1/9092'
