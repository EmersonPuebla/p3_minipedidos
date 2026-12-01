package com.minipedidos.consumer;

import com.minipedidos.dto.PedidoEvento;
import com.minipedidos.producer.KafkaPedidoProducer;
import com.minipedidos.service.EventoService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Consumidor Kafka de pedidos.
 *
 * - Grupo de consumidores configurable y concurrencia 2 (tres particiones).
 * - Deserializa el JSON a {@link PedidoEvento} y valida el contrato.
 * - Aplica hasta N reintentos con espera; si falla, publica una alerta en
 *   {@code pedidos-alertas} y confirma el offset para no bloquear la particion.
 * - El ACK es manual: solo se confirma cuando el registro fue procesado o
 *   derivado a la cola de alertas.
 */
@Component
public class KafkaPedidoConsumer {

    private static final Logger log = LoggerFactory.getLogger(KafkaPedidoConsumer.class);

    private final ObjectMapper objectMapper;
    private final EventoService eventos;
    private final KafkaPedidoProducer producer;
    private final int maxReintentos;
    private final long esperaReintentoMs;
    private final long pausaMs;

    /** Idempotencia acotada para entregas repetidas tras un rebalanceo. */
    private final Set<String> procesados = ConcurrentHashMap.newKeySet();

    public KafkaPedidoConsumer(
            ObjectMapper objectMapper,
            EventoService eventos,
            KafkaPedidoProducer producer,
            @Value("${demo.kafka.reintentos:3}") int maxReintentos,
            @Value("${demo.kafka.espera-reintento-ms:500}") long esperaReintentoMs,
            @Value("${demo.kafka.pausa-ms:250}") long pausaMs) {

        this.objectMapper = objectMapper;
        this.eventos = eventos;
        this.producer = producer;
        this.maxReintentos = Math.max(1, maxReintentos);
        this.esperaReintentoMs = Math.max(0, esperaReintentoMs);
        this.pausaMs = Math.max(0, pausaMs);
    }

    @KafkaListener(
            id = "kafkaPedidoConsumer",
            topics = KafkaPedidoProducer.TOPICO_PEDIDOS,
            groupId = "${spring.kafka.consumer.group-id}",
            concurrency = "${demo.kafka.consumidores:2}"
    )
    public void recibir(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String idEntrega = record.topic() + "-" + record.partition() + "-" + record.offset()
                + "-" + record.key();

        if (!procesados.add(idEntrega)) {
            log.info("Kafka duplicado ignorado: {}", idEntrega);
            ack.acknowledge();
            return;
        }
        if (procesados.size() > 10_000) {
            procesados.clear();
        }

        PedidoEvento evento = null;
        Exception ultimoError = null;

        for (int intento = 1; intento <= maxReintentos; intento++) {
            try {
                evento = objectMapper.readValue(record.value(), PedidoEvento.class);
                evento.validar();
                procesar(evento, record);
                ack.acknowledge();
                return;
            } catch (Exception e) {
                ultimoError = e;
                log.warn("Kafka reintento {}/{} topico={} particion={} offset={} clave={}: {}",
                        intento, maxReintentos, record.topic(), record.partition(),
                        record.offset(), record.key(), e.getMessage());

                if (intento < maxReintentos) {
                    dormir(esperaReintentoMs * intento);
                }
            }
        }

        String motivo = ultimoError == null ? "Error desconocido" : ultimoError.getMessage();
        log.error("Kafka registro derivado a {}: topico={} particion={} offset={} clave={} motivo={}",
                KafkaPedidoProducer.TOPICO_ALERTAS, record.topic(), record.partition(),
                record.offset(), record.key(), motivo);

        PedidoEvento alerta = evento;
        if (alerta == null) {
            alerta = new PedidoEvento(
                    0L, "kafka-" + idEntrega,
                    "desconocido", "desconocido", 1,
                    "ERROR", PedidoEvento.ERROR, "KAFKA", motivo,
                    System.currentTimeMillis());
        } else {
            alerta = new PedidoEvento(
                    alerta.pedidoId(), alerta.messageId(), alerta.cliente(),
                    alerta.producto(), alerta.cantidad(), "ERROR",
                    PedidoEvento.ERROR, "KAFKA", motivo, System.currentTimeMillis());
        }
        producer.publicar(KafkaPedidoProducer.TOPICO_ALERTAS, alerta);

        eventos.publicar("KAFKA_ERROR",
                "Evento Kafka no procesable; derivado a " + KafkaPedidoProducer.TOPICO_ALERTAS,
                EventoService.datos(
                        "topico", record.topic(),
                        "particion", record.partition(),
                        "offset", record.offset(),
                        "clave", record.key(),
                        "error", motivo));

        // Se confirma para no reintentar indefinidamente un mensaje veneno.
        ack.acknowledge();
    }

    private void procesar(PedidoEvento evento, ConsumerRecord<String, String> record) {

        String hilo = Thread.currentThread().getName();
        log.info("Kafka recibido: pedido={} tipo={} topico={} particion={} offset={} hilo={}",
                evento.pedidoId(), evento.tipoEvento(), record.topic(),
                record.partition(), record.offset(), hilo);

        // Simula trabajo de negocio para que se aprecie el reparto entre hilos.
        dormir(pausaMs);

        eventos.publicar("KAFKA_EVENTO_RECIBIDO",
                "Kafka: " + evento.tipoEvento() + " del pedido #"
                        + evento.pedidoId() + " procesado por " + hilo,
                EventoService.datos(
                        "pedidoId", evento.pedidoId(),
                        "messageId", evento.messageId(),
                        "cliente", evento.cliente(),
                        "producto", evento.producto(),
                        "cantidad", evento.cantidad(),
                        "tipoEvento", evento.tipoEvento(),
                        "topico", record.topic(),
                        "particion", record.partition(),
                        "offset", record.offset(),
                        "clave", record.key(),
                        "hilo", hilo));
    }

    private void dormir(long milisegundos) {
        if (milisegundos <= 0) {
            return;
        }
        try {
            Thread.sleep(milisegundos);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
