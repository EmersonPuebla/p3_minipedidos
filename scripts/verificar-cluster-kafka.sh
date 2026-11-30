#!/usr/bin/env bash
# Evidencias del cluster Kafka de 3 brokers.
set -euo pipefail

COMPOSE="${COMPOSE_FILE:-docker-compose-kraft.yml}"
CONTENEDOR="${KAFKA_CONTAINER:-kafka1}"
BROKER="${KAFKA_BROKER:-kafka1:19092}"
GRUPO="${KAFKA_GROUP_ID:-minipedidos-kafka-consumidores}"

echo "== Brokers del cluster =="
docker compose -f "$COMPOSE" exec -T "$CONTENEDOR" \
    /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server "$BROKER" \
    | sed -n '1,12p'

echo
echo "== Topicos =="
docker compose -f "$COMPOSE" exec -T "$CONTENEDOR" \
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BROKER" --list

for topico in pedidos-creados pedidos-alertas; do
    echo
    echo "== $topico =="
    docker compose -f "$COMPOSE" exec -T "$CONTENEDOR" \
        /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BROKER" \
        --describe --topic "$topico"
done

echo
echo "== Consumer group $GRUPO =="
docker compose -f "$COMPOSE" exec -T "$CONTENEDOR" \
    /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$BROKER" \
    --describe --group "$GRUPO" || true

echo
echo "== Consumer group alertas =="
docker compose -f "$COMPOSE" exec -T "$CONTENEDOR" \
    /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$BROKER" \
    --describe --group "minipedidos-alertas-consumidores" || true
