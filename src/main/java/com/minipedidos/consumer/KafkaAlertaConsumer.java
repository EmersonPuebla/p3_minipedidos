package com.minipedidos.consumer;

import com.minipedidos.dto.PedidoEvento;
import com.minipedidos.producer.KafkaPedidoProducer;
import com.minipedidos.service.EventoService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/**
 * Consumidor del topico de alertas.
 *
 * Demuestra un segundo consumer group independiente del flujo principal:
 * los errores de RabbitMQ y los eventos Kafka no procesables llegan aqui,
 * se registran en logs y se reflejan en el monitor SSE.
 */
@Component
public class KafkaAlertaConsumer {

    private static final Logger log = LoggerFactory.getLogger(KafkaAlertaConsumer.class);

    private final ObjectMapper objectMapper;
    private final EventoService eventos;

    public KafkaAlertaConsumer(ObjectMapper objectMapper, EventoService eventos) {
        this.objectMapper = objectMapper;
        this.eventos = eventos;
    }

    @KafkaListener(
            id = "kafkaAlertaConsumer",
            topics = KafkaPedidoProducer.TOPICO_ALERTAS,
            groupId = "minipedidos-alertas-consumidores",
            concurrency = "1"
    )
    public void recibirAlerta(ConsumerRecord<String, String> record, Acknowledgment ack) {
        try {
            PedidoEvento alerta = objectMapper.readValue(record.value(), PedidoEvento.class);

            log.warn("ALERTA Kafka: pedido={} tipo={} motivo={} topico={} particion={} offset={}",
                    alerta.pedidoId(), alerta.tipoEvento(), alerta.detalle(),
                    record.topic(), record.partition(), record.offset());

            eventos.publicar("KAFKA_ALERTA",
                    "Alerta del pedido #" + alerta.pedidoId() + ": " + alerta.detalle(),
                    EventoService.datos(
                            "pedidoId", alerta.pedidoId(),
                            "tipoEvento", alerta.tipoEvento(),
                            "detalle", alerta.detalle(),
                            "topico", record.topic(),
                            "particion", record.partition(),
                            "offset", record.offset(),
                            "clave", record.key()));
        } catch (Exception e) {
            log.error("Alerta Kafka no deserializable: topico={} particion={} offset={} error={}",
                    record.topic(), record.partition(), record.offset(), e.getMessage());
        } finally {
            ack.acknowledge();
        }
    }
}
