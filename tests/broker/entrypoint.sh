#!/bin/bash
# Formats the KRaft storage with the SCRAM user of the tests, then starts the broker.
set -e
/opt/kafka/bin/kafka-storage.sh format -t "$(/opt/kafka/bin/kafka-storage.sh random-uuid)" \
  -c /broker/server.properties \
  --add-scram "SCRAM-SHA-512=[name=${KAFKA_TEST_USER:-tester},password=${KAFKA_TEST_PASSWORD:-tester-secret}]"
exec /opt/kafka/bin/kafka-server-start.sh /broker/server.properties
