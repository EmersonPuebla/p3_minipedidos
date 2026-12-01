package com.minipedidos.service;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicExistsException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Administracion de Kafka mediante AdminClient.
 *
 * Cubre las operaciones exigidas por la rubrica: listar/crear/eliminar
 * topicos, consultar y modificar configuraciones (retencion, cleanup policy,
 * replicas), listar brokers y grupos de consumidores con su lag.
 */
@Service
public class KafkaAdminService {

    private static final int TIMEOUT_SEGUNDOS = 10;
    private static final List<String> CONFIGURACIONES_VISIBLES = List.of(
            "retention.ms",
            "retention.bytes",
            "cleanup.policy",
            "min.insync.replicas",
            "segment.ms",
            "max.message.bytes"
    );

    private final Properties propiedades = new Properties();
    private final AtomicBoolean failoverEnCurso = new AtomicBoolean(false);

    public KafkaAdminService(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {

        propiedades.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        propiedades.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
        propiedades.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000");
        propiedades.put(AdminClientConfig.CLIENT_ID_CONFIG, "minipedidos-admin");
    }

    public String bootstrapServers() {
        return String.valueOf(propiedades.get(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG));
    }

    // ------------------------------------------------------------------
    // Topicos
    // ------------------------------------------------------------------

    public List<String> listarTopicos() throws Exception {
        try (AdminClient admin = AdminClient.create(propiedades)) {
            List<String> topicos = new ArrayList<>(
                    admin.listTopics().names().get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS));
            topicos.removeIf(nombre -> nombre.startsWith("__"));
            topicos.sort(String::compareTo);
            return topicos;
        }
    }

    public Map<String, Object> describirTopico(String nombre) throws Exception {
        try (AdminClient admin = AdminClient.create(propiedades)) {
            TopicDescription descripcion = admin.describeTopics(List.of(nombre))
                    .allTopicNames()
                    .get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS)
                    .get(nombre);

            List<Map<String, Object>> particiones = new ArrayList<>();
            for (TopicPartitionInfo particion : descripcion.partitions()) {
                Node lider = particion.leader();
                Map<String, Object> datos = new LinkedHashMap<>();
                datos.put("particion", particion.partition());
                datos.put("lider", lider != null ? lider.id() : -1);
                datos.put("replicas", particion.replicas().stream().map(Node::id).toList());
                datos.put("isr", particion.isr().stream().map(Node::id).toList());
                particiones.add(datos);
            }
            particiones.sort(Comparator.comparingInt(p -> (Integer) p.get("particion")));

            Map<String, Object> resultado = new LinkedHashMap<>();
            resultado.put("nombre", nombre);
            resultado.put("cantidadParticiones", descripcion.partitions().size());
            resultado.put("particiones", particiones);
            return resultado;
        }
    }

    public Map<String, String> consultarConfiguracion(String nombre) throws Exception {
        try (AdminClient admin = AdminClient.create(propiedades)) {
            ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
            Config configuracion = admin.describeConfigs(List.of(recurso))
                    .all()
                    .get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS)
                    .get(recurso);

            Map<String, String> resultado = new TreeMap<>();
            for (ConfigEntry entrada : configuracion.entries()) {
                if (CONFIGURACIONES_VISIBLES.contains(entrada.name())) {
                    resultado.put(entrada.name(), entrada.value());
                }
            }
            return resultado;
        }
    }

    public Map<String, Object> crearTopico(
            String nombre,
            int particiones,
            short replicas,
            Map<String, String> configuracionExtra) throws Exception {

        validarNombre(nombre);
        if (particiones < 1 || particiones > 20) {
            throw new IllegalArgumentException("Las particiones deben estar entre 1 y 20.");
        }
        if (replicas < 1 || replicas > 3) {
            throw new IllegalArgumentException("El factor de replicacion debe estar entre 1 y 3.");
        }

        Map<String, String> configuracion = new HashMap<>();
        configuracion.put("retention.ms", "604800000");
        configuracion.put("cleanup.policy", "delete");
        configuracion.put("min.insync.replicas", replicas > 1 ? "2" : "1");
        if (configuracionExtra != null) {
            configuracion.putAll(configuracionExtra);
        }

        try (AdminClient admin = AdminClient.create(propiedades)) {
            NewTopic nuevo = new NewTopic(nombre, particiones, replicas);
            nuevo.configs(configuracion);
            admin.createTopics(List.of(nuevo))
                    .all()
                    .get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS);

            Map<String, Object> resultado = new LinkedHashMap<>();
            resultado.put("nombre", nombre);
            resultado.put("particiones", particiones);
            resultado.put("replicas", replicas);
            resultado.put("retencionMs", Long.parseLong(configuracion.get("retention.ms")));
            resultado.put("cleanupPolicy", configuracion.get("cleanup.policy"));
            resultado.put("mensaje", "Topico creado correctamente.");
            return resultado;
        }
    }

    /** Idempotente: se usa al iniciar la aplicacion. */
    public boolean crearTopicoSiNoExiste(String nombre, int particiones, short replicas)
            throws Exception {

        try {
            crearTopico(nombre, particiones, replicas, null);
            return true;
        } catch (Exception e) {
            if (causaEs(e, TopicExistsException.class)) {
                return false;
            }
            throw e;
        }
    }

    public void eliminarTopico(String nombre) throws Exception {
        validarNombre(nombre);
        try (AdminClient admin = AdminClient.create(propiedades)) {
            admin.deleteTopics(List.of(nombre))
                    .all()
                    .get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS);
        }
    }

    /**
     * Failover real de laboratorio: detiene el broker lider de la particion
     * seleccionada para que Kafka elija otra replica. El broker se vuelve a
     * levantar automaticamente 15 segundos despues.
     */
    public Map<String, Object> failoverLider(String topico, int particion) throws Exception {
        validarNombre(topico);
        if (particion < 0) {
            throw new IllegalArgumentException("La particion no es valida.");
        }
        if (!failoverEnCurso.compareAndSet(false, true)) {
            throw new IllegalStateException("Ya hay un failover en curso.");
        }

        try (AdminClient admin = AdminClient.create(propiedades)) {
            TopicDescription descripcion = admin.describeTopics(List.of(topico))
                    .allTopicNames()
                    .get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS)
                    .get(topico);

            TopicPartitionInfo info = descripcion.partitions().stream()
                    .filter((p) -> p.partition() == particion)
                    .findFirst()
                    .orElseThrow(() -> new IllegalArgumentException(
                            "La particion " + particion + " no existe en " + topico + "."));

            if (info.leader() == null) {
                throw new IllegalStateException("La particion no tiene lider disponible.");
            }

            int lider = info.leader().id();
            if (lider < 1 || lider > 3) {
                throw new IllegalStateException("Broker lider fuera del rango del laboratorio.");
            }

            String contenedor = "kafka" + lider;
            Process stop = new ProcessBuilder(dockerBinario(), "stop", contenedor)
                    .redirectErrorStream(true)
                    .start();
            if (!stop.waitFor(15, TimeUnit.SECONDS) || stop.exitValue() != 0) {
                failoverEnCurso.set(false);
                throw new IllegalStateException("No se pudo detener " + contenedor + ".");
            }

            CompletableFuture.delayedExecutor(15, TimeUnit.SECONDS).execute(() -> {
                try {
                    Process start = new ProcessBuilder(dockerBinario(), "start", contenedor)
                            .redirectErrorStream(true)
                            .start();
                    start.waitFor(20, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                    // El broker queda detenido; el operador puede levantarlo a mano.
                } finally {
                    failoverEnCurso.set(false);
                }
            });

            Map<String, Object> resultado = new LinkedHashMap<>();
            resultado.put("mensaje", "Broker " + contenedor
                    + " detenido 15 s; Kafka debe elegir otra replica como lider.");
            resultado.put("topico", topico);
            resultado.put("particion", particion);
            resultado.put("liderDetenido", lider);
            resultado.put("replicas", info.replicas().stream().map(Node::id).toList());
            return resultado;
        } catch (Exception e) {
            failoverEnCurso.set(false);
            throw e;
        }
    }

    private String dockerBinario() {
        return java.nio.file.Files.exists(java.nio.file.Path.of("/usr/bin/docker"))
                ? "/usr/bin/docker"
                : "docker";
    }

    // ------------------------------------------------------------------
    // Configuraciones
    // ------------------------------------------------------------------

    public Map<String, Object> modificarRetencion(String nombre, int dias) throws Exception {
        if (dias < 1 || dias > 365) {
            throw new IllegalArgumentException("La retencion debe estar entre 1 y 365 dias.");
        }
        long milisegundos = dias * 86_400_000L;
        modificarConfiguracion(nombre, Map.of("retention.ms", String.valueOf(milisegundos)));

        Map<String, Object> resultado = new LinkedHashMap<>();
        resultado.put("nombre", nombre);
        resultado.put("retencionDias", dias);
        resultado.put("retencionMs", milisegundos);
        resultado.put("mensaje", "Retencion actualizada correctamente.");
        return resultado;
    }

    public void modificarConfiguracion(String nombre, Map<String, String> cambios)
            throws Exception {

        validarNombre(nombre);
        if (cambios == null || cambios.isEmpty()) {
            throw new IllegalArgumentException("Debe indicar al menos una configuracion.");
        }

        List<AlterConfigOp> operaciones = new ArrayList<>();
        for (Map.Entry<String, String> cambio : cambios.entrySet()) {
            if (!CONFIGURACIONES_VISIBLES.contains(cambio.getKey())) {
                throw new IllegalArgumentException(
                        "Configuracion no permitida: " + cambio.getKey());
            }
            operaciones.add(new AlterConfigOp(
                    new ConfigEntry(cambio.getKey(), cambio.getValue()),
                    AlterConfigOp.OpType.SET));
        }

        ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
        try (AdminClient admin = AdminClient.create(propiedades)) {
            admin.incrementalAlterConfigs(Map.of(recurso, operaciones))
                    .all()
                    .get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS);
        }
    }

    // ------------------------------------------------------------------
    // Brokers y grupos de consumidores
    // ------------------------------------------------------------------

    public Map<String, Object> listarBrokers() throws Exception {
        try (AdminClient admin = AdminClient.create(propiedades)) {
            var cluster = admin.describeCluster();
            List<Map<String, Object>> brokers = new ArrayList<>();
            for (Node nodo : cluster.nodes().get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS)) {
                Map<String, Object> datos = new LinkedHashMap<>();
                datos.put("id", nodo.id());
                datos.put("host", nodo.host());
                datos.put("puerto", nodo.port());
                datos.put("rack", nodo.rack());
                brokers.add(datos);
            }
            brokers.sort(Comparator.comparingInt(b -> (Integer) b.get("id")));

            Map<String, Object> resultado = new LinkedHashMap<>();
            resultado.put("clusterId", cluster.clusterId().get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS));
            resultado.put("controller", cluster.controller()
                    .get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS).id());
            resultado.put("cantidadBrokers", brokers.size());
            resultado.put("brokers", brokers);
            return resultado;
        }
    }

    public List<Map<String, Object>> listarGrupos() throws Exception {
        try (AdminClient admin = AdminClient.create(propiedades)) {
            List<Map<String, Object>> grupos = new ArrayList<>();
            for (ConsumerGroupListing grupo : admin.listConsumerGroups()
                    .all().get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS)) {
                Map<String, Object> datos = new LinkedHashMap<>();
                datos.put("grupo", grupo.groupId());
                datos.put("estado", grupo.state().map(Enum::name).orElse("DESCONOCIDO"));
                datos.put("simple", grupo.isSimpleConsumerGroup());
                grupos.add(datos);
            }
            grupos.sort(Comparator.comparing(g -> String.valueOf(g.get("grupo"))));
            return grupos;
        }
    }

    /**
     * Describe un grupo y calcula el consumer lag por particion:
     * lag = log-end-offset - offset confirmado por el grupo.
     */
    public Map<String, Object> describirGrupo(String grupo) throws Exception {
        try (AdminClient admin = AdminClient.create(propiedades)) {
            ConsumerGroupDescription descripcion = admin.describeConsumerGroups(List.of(grupo))
                    .all()
                    .get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS)
                    .get(grupo);

            Map<TopicPartition, OffsetAndMetadata> offsets = admin
                    .listConsumerGroupOffsets(grupo)
                    .partitionsToOffsetAndMetadata()
                    .get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS);

            Map<TopicPartition, OffsetSpec> consulta = new HashMap<>();
            for (TopicPartition tp : offsets.keySet()) {
                consulta.put(tp, OffsetSpec.latest());
            }

            Map<TopicPartition, ListOffsetsResultInfo> finales = consulta.isEmpty()
                    ? Map.of()
                    : admin.listOffsets(consulta).all().get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS);

            List<Map<String, Object>> particiones = new ArrayList<>();
            long lagTotal = 0;
            for (Map.Entry<TopicPartition, OffsetAndMetadata> entrada : offsets.entrySet()) {
                TopicPartition tp = entrada.getKey();
                long actual = entrada.getValue().offset();
                long fin = finales.containsKey(tp) ? finales.get(tp).offset() : actual;
                long lag = Math.max(0, fin - actual);
                lagTotal += lag;

                Map<String, Object> datos = new LinkedHashMap<>();
                datos.put("topico", tp.topic());
                datos.put("particion", tp.partition());
                datos.put("currentOffset", actual);
                datos.put("logEndOffset", fin);
                datos.put("lag", lag);
                particiones.add(datos);
            }
            particiones.sort(Comparator
                    .comparing((Map<String, Object> p) -> String.valueOf(p.get("topico")))
                    .thenComparingInt(p -> (Integer) p.get("particion")));

            List<Map<String, Object>> miembros = new ArrayList<>();
            for (MemberDescription miembro : descripcion.members()) {
                Map<String, Object> datos = new LinkedHashMap<>();
                datos.put("memberId", miembro.consumerId());
                datos.put("clientId", miembro.clientId());
                datos.put("host", miembro.host());
                datos.put("particiones", miembro.assignment().topicPartitions().stream()
                        .map(tp -> tp.topic() + "-" + tp.partition())
                        .toList());
                miembros.add(datos);
            }

            Map<String, Object> resultado = new LinkedHashMap<>();
            resultado.put("grupo", grupo);
            resultado.put("estado", descripcion.state().name());
            resultado.put("cantidadMiembros", descripcion.members().size());
            resultado.put("lagTotal", lagTotal);
            resultado.put("miembros", miembros);
            resultado.put("particiones", particiones);
            return resultado;
        }
    }

    // ------------------------------------------------------------------
    // Utilidades
    // ------------------------------------------------------------------

    private void validarNombre(String nombre) {
        if (nombre == null || !nombre.matches("[a-zA-Z0-9._-]{1,249}")
                || nombre.equals(".") || nombre.equals("..")) {
            throw new IllegalArgumentException("El nombre del topico no es valido.");
        }
    }

    private boolean causaEs(Throwable error, Class<? extends Throwable> tipo) {
        Throwable actual = error;
        while (actual != null) {
            if (tipo.isInstance(actual)) {
                return true;
            }
            actual = actual.getCause();
        }
        return false;
    }
}
