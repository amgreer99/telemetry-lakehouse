# Kafka 4.1 KRaft, one process, on a clean Ubuntu 24.04 host.   SYNTHETIC DATA ONLY.
## step: install Java
apt-get update -q && apt-get install -y -q openjdk-21-jre-headless
## step: download and unpack Kafka
curl -fsSL https://archive.apache.org/dist/kafka/4.1.0/kafka_2.13-4.1.0.tgz | tar -xz -C /opt
ln -sfn /opt/kafka_2.13-4.1.0 /opt/kafka
## step: user, directories, config
useradd --system --home /var/lib/kafka-home --shell /usr/sbin/nologin kafka
install -d -o kafka /srv/kafka /var/log/kafka /etc/kafka
install -m 644 server.properties /etc/kafka/server.properties
## step: format the log directory
sudo -u kafka /opt/kafka/bin/kafka-storage.sh format -t "$(/opt/kafka/bin/kafka-storage.sh random-uuid)" -c /etc/kafka/server.properties
## step: unit, start
install -m 644 kafka.service /etc/systemd/system/kafka.service
systemctl daemon-reload && systemctl enable --now kafka
## ready
/opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --if-not-exists --topic d5 >/dev/null 2>&1 && echo ok | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092 --topic d5 2>/dev/null && /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 --topic d5 --from-beginning --max-messages 1 --timeout-ms 10000 2>/dev/null | grep -q ok
## probe
timeout 3 bash -c '</dev/tcp/127.0.0.1/9092'
