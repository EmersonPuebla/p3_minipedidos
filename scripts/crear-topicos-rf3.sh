#!/usr/bin/env bash
# Crea los dos topicos de la P3 con 3 particiones y 3 replicas.
# Uso en la EC2, desde la raiz del repo:
#   ./scripts/crear-topicos-rf3.sh
set -euo pipefail

COMPOSE="${COMPOSE_FILE:-docker-compose-kraft.yml}"
CONTENEDOR="${KAFKA_CONTAINER:-kafka1}"
BROKER="${KAFKA_BROKER:-kafka1:19092}"
TOPICOS=("pedidos-creados" "pedidos-alertas")
KAFKA_TOPICS="/opt/kafka/bin/kafka-topics.sh"

echo "== Creando topicos con 3 particiones y 3 replicas =="

for topico in "${TOPICOS[@]}"; do
    if docker compose -f "$COMPOSE" exec -T "$CONTENEDOR" "$KAFKA_TOPICS" \
        --bootstrap-server "$BROKER" --describe --topic "$topico" >/dev/null 2>&1; then
        echo "El topico $topico ya existe. Verificando replicas..."
    else
        docker compose -f "$COMPOSE" exec -T "$CONTENEDOR" "$KAFKA_TOPICS" \
            --bootstrap-server "$BROKER" \
            --create --if-not-exists \
            --topic "$topico" \
            --partitions 3 \
            --replication-factor 3 \
            --config retention.ms=604800000 \
            --config cleanup.policy=delete \
            --config min.insync.replicas=2
    fi

    docker compose -f "$COMPOSE" exec -T "$CONTENEDOR" "$KAFKA_TOPICS" \
        --bootstrap-server "$BROKER" --describe --topic "$topico"
done

echo "Listo."
