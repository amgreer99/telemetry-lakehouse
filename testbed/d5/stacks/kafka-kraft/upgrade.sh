# 4.1.0 -> 4.1.1: unpack beside the old one, switch the link, restart.
## step: download and unpack
curl -fsSL https://archive.apache.org/dist/kafka/4.1.1/kafka_2.13-4.1.1.tgz | tar -xz -C /opt
## step: switch and restart
ln -sfn /opt/kafka_2.13-4.1.1 /opt/kafka && systemctl restart kafka
## ready
/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 --topic d5 --from-beginning --max-messages 1 --timeout-ms 10000 2>/dev/null | grep -q ok
