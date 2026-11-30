# Guion de presentación EP6 · 5–10 minutos

> Meta: cubrir los 9 indicadores de la pauta EP6. Duración objetivo: **7–8 min**.
> Demo principal: EC2 con 3 ZooKeeper + 3 brokers Kafka + Kafka UI + RabbitMQ.

## Antes de presentar (checklist de 2 minutos)

```bash
# En la EC2
cd /opt/minipedidos
docker compose -f docker-compose-eft.yml ps
sudo systemctl status minipedidos --no-pager
curl -s http://localhost:8080/api/salud
docker compose -f docker-compose-eft.yml exec kafka1 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 \
  --describe --topic pedidos-creados
```

Abrir en pestañas:

1. `http://IP_PUBLICA:8080/` → panel MiniPedidos.
2. `http://IP_PUBLICA:8080/admin/index.html` → administración Kafka.
3. `http://IP_PUBLICA:8081` → Kafka UI.
4. `http://IP_PUBLICA:15672` → RabbitMQ.

---

## 1. Arquitectura (45 s)

**Decir:**

> “MiniPedidos recibe pedidos por una API REST y un panel web. RabbitMQ procesa el flujo transaccional con ACK/NACK, reintentos y DLQ. Kafka difunde los mismos pedidos como eventos para analítica, alertas y monitoreo en tiempo real. Todo corre en una EC2 con Docker Compose.”

**Mostrar:** `docker compose ps` con Rabbit, 3 ZooKeeper, 3 Kafka y Kafka UI.

**Indicador:** arquitectura general y función de cada componente.

---

## 2. Clúster Kafka: 3 ZooKeeper + 3 brokers (60 s)

**Decir:**

> “ZooKeeper mantiene el metadata del clúster: qué brokers existen, quién es líder de cada partición y el estado de las réplicas. Los 3 brokers reparten las particiones y se replican entre sí. Si un broker cae, otro puede asumir el liderazgo. Esta configuración entrega tolerancia a fallos y disponibilidad.”

**Mostrar:** Kafka UI → Brokers. Deben aparecer 3 brokers y el controller.

**Indicador:** 10 % arquitectura Kafka.

---

## 3. Dos tópicos, 3 particiones y 3 réplicas (60 s)

**Decir:**

> “Tenemos `pedidos-creados` y `pedidos-alertas`, ambos con 3 particiones y factor de replicación 3. Las particiones permiten paralelismo: distintos consumidores del mismo grupo procesan particiones distintas. Las réplicas permiten sobrevivir a la caída de un broker. Con 3 réplicas, cada mensaje existe en los 3 brokers.”

**Mostrar en Kafka UI:** Topics → `pedidos-creados` → 3 particiones → réplicas `1,2,3` e ISR `1,2,3`. Repetir con `pedidos-alertas`.

**Comando de respaldo:**

```bash
docker compose -f docker-compose-eft.yml exec kafka1 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 \
  --describe --topic pedidos-creados
```

**Indicador:** 10 % topics/particiones/réplicas.

---

## 4. Diseño de los eventos (45 s)

**Decir:**

> “El evento es un DTO `PedidoEvento`: `pedidoId`, `messageId`, `cliente`, `producto`, `cantidad`, `estado`, `tipoEvento`, `origen`, `detalle` y `fecha`. El `messageId` permite idempotencia y trazabilidad; `tipoEvento` distingue creado, procesado, reintento y error; `pedidoId` se usa como clave para conservar el orden por pedido dentro de una partición.”

**Mostrar:** el JSON de un evento en Kafka UI.

**Indicador:** 6 % diseño de eventos.

---

## 5. Flujo productor → consumidor en vivo (75 s)

**Acciones:**

1. En el panel, crear un pedido: `Ana / Notebook / 2`.
2. Ir a Kafka UI → `pedidos-creados` → Messages.
3. Mostrar dos eventos: `PEDIDO_CREADO` y `PEDIDO_PROCESADO`, con partición y offset.
4. Mostrar en la terminal el log del consumidor:

```bash
docker logs -f kafka 2>/dev/null || true
sudo journalctl -u minipedidos -f
```

**Decir:**

> “El productor envía con `acks=all` y clave `pedidoId`. El consumidor usa `@KafkaListener`, grupo `minipedidos-kafka-consumidores` y concurrencia 2. Cada evento se valida, se registra con tópico, partición, offset e hilo, y se confirma manualmente. El segundo grupo, `minipedidos-alertas-consumidores`, consume `pedidos-alertas`.”

**Indicador:** 12 % flujo de producción/consumo.

---

## 6. Tiempo real y reacción a eventos (60 s)

**Acciones:**

1. Simular error permanente: cliente `error`, tipo `rechazado`.
2. Mostrar el evento `PEDIDO_ERROR` en `pedidos-alertas`.
3. Mostrar el mensaje en `pedidos.dlq` en RabbitMQ.
4. Simular `TEMPORAL` / `temporal`: mostrar reintento y luego `PROCESADO`.
5. Mostrar el monitor SSE del panel actualizándose solo.

**Decir:**

> “El panel se actualiza por Server-Sent Events. RabbitMQ usa ACK/NACK manual: error permanente a DLQ, error temporal a cola de reintento con TTL. Kafka refleja el estado en `pedidos-alertas`, lo que permite monitoreo y alertas en tiempo real.”

**Indicador:** 12 % respuesta a eventos en tiempo real.

---

## 7. Administración y conceptos (60 s)

**Acciones en `/admin/index.html`:**

1. Listar tópicos.
2. Consultar particiones y réplicas.
3. Consultar configuración: `retention.ms=604800000`, `cleanup.policy=delete`, `min.insync.replicas=2`.
4. Crear un tópico `pedidos-demo` con 3 particiones y 3 réplicas.
5. Cambiar retención a 3 días y volver a consultar.

**Decir:**

> “La retención define cuánto tiempo se conservan los mensajes. `cleanup.policy=delete` elimina segmentos antiguos. `min.insync.replicas=2` exige que al menos dos réplicas confirmen. Los consumer groups balancean particiones entre consumidores.”

**Indicador:** 15 % administración de Kafka.

---

## 8. Monitoreo: offsets y lag (60 s)

**Mostrar en el panel o Kafka UI:**

- Consumer group `minipedidos-kafka-consumidores`: 2 miembros.
- Consumer group `minipedidos-alertas-consumidores`: 1 miembro.
- Offsets actuales, log-end offset y **lag 0**.

**Decir:**

> “El lag es la diferencia entre el último offset producido y el último confirmado por el grupo. Si sube, el consumidor no está alcanzando la producción. Con offsets y lag detectamos cuellos de botella y anticipamos problemas operacionales.”

**Indicador:** 15 % monitoreo.

---

## 9. Casos de uso y cierre (45 s)

**Decir:**

> “Los casos de uso son: pedidos en tiempo real, alertas de pedidos fallidos, analítica de eventos y monitoreo operativo. Los tópicos y consumer groups separan responsabilidades; las políticas de retención se ajustan por caso. RabbitMQ garantiza el procesamiento transaccional y Kafka la difusión y el análisis.”

**Cierre:**

> “La solución integra RabbitMQ y Kafka sin acoplar los flujos, con administración, DLQ, reintentos, monitoreo y una demo reproducible en Docker Compose sobre EC2.”

**Indicador:** 15 % casos de uso.

---

## Plan B si falla la demo en vivo

Tener capturas o, en su defecto, ejecutar en local:

```bash
cd /tmp/p3test
docker compose up -d          # o podman con los servicios equivalentes
./mvnw spring-boot:run
```

Mostrar:

- `docs/VERIFICACION_P3.md` con los resultados ya probados.
- Kafka UI y panel admin desde local.

## Frases clave para la rúbrica

- ZooKeeper: metadata, líderes, estado de réplicas.
- 3 brokers: tolerancia a fallos, rebalanceo, alta disponibilidad.
- 3 particiones: paralelismo y distribución de carga.
- 3 réplicas: durabilidad; sobrevive a la caída de un broker.
- Consumer group: reparte particiones; lag mide atraso.
- Retención: tiempo de vida del evento; `delete` vs `compact` según uso.
- DTO: contrato explícito, validable, con `messageId` para idempotencia.
