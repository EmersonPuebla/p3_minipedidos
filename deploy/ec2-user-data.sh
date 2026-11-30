#!/bin/bash
# ============================================================
# MiniPedidos P3/EP6 - user-data para EC2 Ubuntu 24.04
# Instancia recomendada: t3.large (2 vCPU, 8 GB), disco 30 GB.
# Puertos de Security Group: 22, 8080, 8081, 15672
# ============================================================
set -euxo pipefail

apt-get update
apt-get install -y docker.io docker-compose-v2 git openjdk-17-jdk curl

systemctl enable --now docker
usermod -aG docker ubuntu || true

# Codigo de la P3 (Kafka + Rabbit + panel)
if [ ! -d /opt/minipedidos/.git ]; then
    git clone https://github.com/EmersonPuebla/p3_minipedidos.git /opt/minipedidos
fi

cd /opt/minipedidos

# Cluster: 3 RabbitMQ + 3 ZooKeeper + 3 Kafka + Kafka UI
docker compose -f docker-compose-eft.yml up -d

# Esperar a que el primer broker responda
for intento in $(seq 1 60); do
    if docker compose -f docker-compose-eft.yml exec -T kafka1 \
        /opt/kafka/bin/kafka-broker-api-versions.sh \
        --bootstrap-server kafka1:9092 >/dev/null 2>&1; then
        break
    fi
    sleep 5
done

# Compilar la aplicacion
./mvnw -q -DskipTests package

# Servicio del backend
cat > /etc/systemd/system/minipedidos.service <<'UNIT'
[Unit]
Description=MiniPedidos P3 - RabbitMQ + Kafka
After=docker.service network-online.target
Requires=docker.service

[Service]
WorkingDirectory=/opt/minipedidos
Environment=KAFKA_BOOTSTRAP_SERVERS=localhost:29092
Environment=KAFKA_PARTICIONES=3
Environment=KAFKA_REPLICAS=3
Environment=RABBITMQ_USER=minipedidos
Environment=RABBITMQ_PASSWORD=minipedidos
ExecStart=/usr/bin/java -jar /opt/minipedidos/target/minipedidos-0.0.1-SNAPSHOT.jar
Restart=on-failure
RestartSec=10
User=ubuntu

[Install]
WantedBy=multi-user.target
UNIT

systemctl daemon-reload
systemctl enable --now minipedidos

# Evidencias de que el cluster quedo con 3 brokers y topicos replicados
sleep 20
docker compose -f docker-compose-eft.yml ps || true
docker compose -f docker-compose-eft.yml exec -T kafka1 \
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 \
    --describe --topic pedidos-creados || true
