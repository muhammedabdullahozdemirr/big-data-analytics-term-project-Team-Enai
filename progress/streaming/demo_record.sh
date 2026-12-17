#!/bin/zsh
# Kayıt demosu: zsh progress/streaming/demo_record.sh
cd "$(dirname "$0")" || exit 1
if ! docker ps --format '{{.Names}}' | grep -qx otto-kafka; then
  echo "   otto-kafka çalışmıyor, başlatılıyor…"
  docker start otto-kafka >/dev/null || { echo "   otto-kafka başlatılamadı (Docker açık mı?)"; exit 1; }
fi
for i in {1..30}; do
  docker exec otto-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1 && break
  sleep 1
done
exec python3 demo_record.py "$@"
