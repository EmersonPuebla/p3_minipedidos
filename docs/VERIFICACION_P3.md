# Verificación funcional P3

Fecha: 30-11-2026
Entorno: Linux, Java 17, Maven 3.10, Podman 6.2 en modo rootless (red host).

> Docker no pudo crear el bridge en este entorno de ejecución, por lo que la
> verificación se hizo con Podman y los mismos servicios del `docker-compose.yml`
> (RabbitMQ 4.2 Management, Kafka 4.1.2 y Kafka UI). La aplicación y la API son
> las mismas que se despliegan con Docker Compose.

## Servicios

| Servicio | Imagen | Estado |
|---|---|---|
| RabbitMQ | `rabbitmq:4.2-management` | Up, Management API 200 |
| Kafka | `apache/kafka:4.1.2` (KRaft) | Up, broker API 9092 OK |
| Kafka UI | `provectuslabs/kafka-ui:v0.7.2` | Up, HTTP 200 en 8081 |

## Flujo RabbitMQ

| Caso | Pedido | Resultado |
|---|---|---|
| Normal | 1001 Ana / Notebook | `PROCESADO`, ACK |
| Error permanente | 1002 `error` | `FALLIDO`, NACK sin requeue, 1 mensaje en `pedidos.dlq` |
| Error temporal | 1003 `TEMPORAL` | reintento 1/3 y luego `PROCESADO` |

Métricas: `pedidos.cola` ready 0, unacked 0; `pedidos.dlq` ready 1; `pedidos.retry.cola` ready 0.

## Flujo Kafka

Tópicos:

- `pedidos-creados`: 3 particiones, réplica 1, `retention.ms=604800000`, `cleanup.policy=delete`, `min.insync.replicas=1`.
- `pedidos-alertas`: 3 particiones, réplica 1.

Consumer groups:

| Grupo | Estado | Miembros | Lag |
|---|---|---|---|
| `minipedidos-kafka-consumidores` | STABLE | 2 | 0 |
| `minipedidos-alertas-consumidores` | STABLE | 1 | 0 |

Eventos observados:

- `pedidos-creados` P0 offset 0: pedido 1001 `PEDIDO_CREADO`.
- `pedidos-creados` P0 offset 1: pedido 1002 `PEDIDO_CREADO`.
- `pedidos-creados` P0 offset 2: pedido 1001 `PEDIDO_PROCESADO`.
- `pedidos-creados` P1 offset 0: pedido 1003 `PEDIDO_CREADO`.
- `pedidos-creados` P1 offset 1: pedido 1003 `PEDIDO_PROCESADO`.
- `pedidos-alertas` P0 offset 0: pedido 1002 `PEDIDO_ERROR` (error permanente).
- `pedidos-alertas` P1 offset 0: pedido 1003 `PEDIDO_REINTENTO`.

Logs del consumidor: `Kafka recibido: pedido=... tipo=... particion=... offset=... hilo=...`
y `ALERTA Kafka: ...` para el tópico de alertas.

## Administración Kafka

| Operación | Resultado |
|---|---|
| `GET /api/admin/kafka/topicos` | `["pedidos-alertas","pedidos-creados"]` |
| `GET /topicos/pedidos-creados` | 3 particiones, líder 1, réplicas `[1]`, ISR `[1]` |
| `POST /topicos` con token | 201, `pedidos-prueba` creado |
| `PUT /topicos/pedidos-prueba/retencion` 3 días | 200, `retention.ms=259200000` |
| `DELETE /topicos/pedidos-prueba` | 200, tópico eliminado |
| `POST /topicos` sin token | 403 |
| Panel `/admin/index.html` | 200 |

## Conclusión

La P3 queda verificada de extremo a extremo: RabbitMQ con DLQ y reintentos,
Kafka con dos tópicos y dos consumer groups, administración de tópicos y
retención desde API/panel, y build con tests en verde.
