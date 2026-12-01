package com.minipedidos.service;

import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Service;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Controla el ciclo de vida de los listeners Kafka sin detener la aplicacion.
 * Sirve para generar lag: se pausan los consumidores, se publican eventos y
 * luego se reanudan para ver como el lag baja.
 */
@Service
public class KafkaConsumidorService {

    private static final String CONTENEDOR_PEDIDOS = "kafkaPedidoConsumer";
    private static final String CONTENEDOR_ALERTAS = "kafkaAlertaConsumer";

    private final KafkaListenerEndpointRegistry registry;

    public KafkaConsumidorService(KafkaListenerEndpointRegistry registry) {
        this.registry = registry;
    }

    public Map<String, Object> estado() {
        Map<String, Object> estado = new LinkedHashMap<>();
        estado.put("pedidos", estaCorriendo(CONTENEDOR_PEDIDOS));
        estado.put("alertas", estaCorriendo(CONTENEDOR_ALERTAS));
        estado.put("pausados", !estaCorriendo(CONTENEDOR_PEDIDOS)
                || !estaCorriendo(CONTENEDOR_ALERTAS));
        return estado;
    }

    public Map<String, Object> pausar() {
        detener(CONTENEDOR_PEDIDOS);
        detener(CONTENEDOR_ALERTAS);
        return estado();
    }

    public Map<String, Object> reanudar() {
        iniciar(CONTENEDOR_PEDIDOS);
        iniciar(CONTENEDOR_ALERTAS);
        return estado();
    }

    private boolean estaCorriendo(String id) {
        MessageListenerContainer contenedor = registry.getListenerContainer(id);
        return contenedor != null && contenedor.isRunning();
    }

    private void detener(String id) {
        MessageListenerContainer contenedor = registry.getListenerContainer(id);
        if (contenedor != null && contenedor.isRunning()) {
            contenedor.stop();
        }
    }

    private void iniciar(String id) {
        MessageListenerContainer contenedor = registry.getListenerContainer(id);
        if (contenedor != null && !contenedor.isRunning()) {
            contenedor.start();
        }
    }
}
