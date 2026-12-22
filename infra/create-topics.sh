#!/bin/bash
# contracts/stream/README.md의 7개 토픽. 다시 실행해도 안전하다.
set -euo pipefail

for topic in \
  carla.run.lifecycle carla.telemetry carla.sensor.metadata carla.sensor.events \
  driving.features driving.events data.quality.events; do
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists \
    --topic "$topic" --partitions 3 --replication-factor 1 --config retention.ms=86400000
done
