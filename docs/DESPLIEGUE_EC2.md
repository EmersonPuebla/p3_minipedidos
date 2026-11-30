# Despliegue en AWS EC2 · P3 / EP6

Objetivo: tener la demo en una EC2 con clúster Kafka de 3 ZooKeeper + 3 brokers,
2 tópicos con 3 particiones y 3 réplicas, Kafka UI, RabbitMQ y el panel MiniPedidos.

## 1. Crear la instancia

- AMI: **Ubuntu Server 24.04 LTS**
- Tipo: **t3.large** (2 vCPU, 8 GB). Con t3.medium el clúster puede quedar corto de RAM.
- Disco: **30 GB gp3**
- Security Group, inbound:

| Puerto | Uso |
|---|---|
| 22 | SSH |
| 8080 | Panel MiniPedidos + API |
| 8081 | Kafka UI |
| 15672 | RabbitMQ Management |

No abras 9092, 2181, 5432 ni 8180 a Internet.

## 2. Opción automática (user-data)

Al crear la instancia, pega el contenido de `deploy/ec2-user-data.sh` en **User data**.
El script:

1. Instala Docker, Compose, Git y Java 17.
2. Clona `p3_minipedidos` en `/opt/minipedidos`.
3. Levanta `docker-compose-eft.yml` (3 RabbitMQ + 3 ZK + 3 Kafka + Kafka UI).
4. Compila y deja el backend como servicio systemd.
5. Crea los tópicos con `KAFKA_REPLICAS=3` y `KAFKA_PARTICIONES=3`.

## 3. Opción manual

```bash
ssh -i llave.pem ubuntu@IP_PUBLICA
sudo apt update
sudo apt install -y docker.io docker-compose-v2 git openjdk-17-jdk
sudo systemctl enable --now docker
sudo usermod -aG docker ubuntu
# cerrar y volver a entrar para aplicar el grupo docker

git clone https://github.com/EmersonPuebla/p3_minipedidos.git
cd p3_minipedidos
docker compose -f docker-compose-eft.yml up -d
docker compose -f docker-compose-eft.yml ps
```

Esperar a que Kafka responda:

```bash
docker compose -f docker-compose-eft.yml exec kafka1 \
  /opt/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server kafka1:9092
```

Compilar y ejecutar:

```bash
./mvnw -q -DskipTests package
KAFKA_BOOTSTRAP_SERVERS=localhost:29092 \
KAFKA_PARTICIONES=3 \
KAFKA_REPLICAS=3 \
java -jar target/minipedidos-0.0.1-SNAPSHOT.jar
```

Dejar el proceso en `tmux`, `screen` o systemd. El `user-data` ya crea el servicio
`minipedidos.service`.

## 4. Verificar que quedó 3/3

```bash
docker compose -f docker-compose-eft.yml exec kafka1 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 \
  --describe --topic pedidos-creados
```

Debe mostrar:

```text
PartitionCount: 3
ReplicationFactor: 3
```

Y en cada partición:

```text
Replicas: 1,2,3   Isr: 1,2,3
```

Si los tópicos ya existían con réplica 1, borrar volúmenes y recrear:

```bash
docker compose -f docker-compose-eft.yml down -v
docker compose -f docker-compose-eft.yml up -d
sudo systemctl restart minipedidos
```

## 5. URLs para la presentación

| Recurso | URL |
|---|---|
| Panel MiniPedidos | `http://IP_PUBLICA:8080/` |
| Administración Kafka | `http://IP_PUBLICA:8080/admin/index.html` |
| Kafka UI | `http://IP_PUBLICA:8081` |
| RabbitMQ | `http://IP_PUBLICA:15672` (minipedidos/minipedidos) |

## 6. Si algo falla

- **No abre 8080**: revisar Security Group y `sudo systemctl status minipedidos`.
- **Kafka UI no conecta**: revisar que kafka1/2/3 estén `Up` y que
  `KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS` apunte a `kafka1:9092,kafka2:9092,kafka3:9092`.
- **Tópicos con réplica 1**: se crearon antes de tener 3 brokers. `down -v` y recrear.
- **Sin memoria**: usar t3.large o detener Rabbit2/Rabbit3 si no se van a mostrar.
- **App no conecta a Kafka**: debe usar `KAFKA_BOOTSTRAP_SERVERS=localhost:29092`
  porque el listener EXTERNAL de kafka1 está publicado en ese puerto.
