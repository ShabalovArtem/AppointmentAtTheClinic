#!/bin/sh
# Creates the topics "name:partitions" listed in TOPICS (the kafka-init service runs it once).
# Existing topics are kept. To start an experiment from scratch, recreate the broker volume (docker compose down -v).
set -eu

BIN=/opt/kafka/bin
for t in $TOPICS; do
  "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "${t%%:*}" --partitions "${t##*:}" --replication-factor 1 \
    --config retention.ms=-1  # the batch panel (O5.5) reads the whole topic: keep events until the volume is reset
done
"$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --list
