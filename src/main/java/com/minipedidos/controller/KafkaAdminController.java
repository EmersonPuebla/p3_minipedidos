package com.minipedidos.controller;

import com.minipedidos.service.KafkaAdminService;
import com.minipedidos.service.KafkaConsumidorService;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/**
 * API administrativa de Kafka.
 *
 * Las lecturas son publicas para el panel; las escrituras exigen el encabezado
 * X-Admin-Token. En la EFT este token se sustituye por el JWT/rol del IDaaS.
 */
@RestController
@RequestMapping("/api/admin/kafka")
public class KafkaAdminController {

    private final KafkaAdminService servicio;
    private final KafkaConsumidorService consumidores;
    private final String tokenAdministrativo;

    public KafkaAdminController(
            KafkaAdminService servicio,
            KafkaConsumidorService consumidores,
            @Value("${demo.kafka.admin-token:minipedidos-admin}") String tokenAdministrativo) {
        this.servicio = servicio;
        this.consumidores = consumidores;
        this.tokenAdministrativo = tokenAdministrativo;
    }

    // ------------------------------------------------------------------
    // Lecturas
    // ------------------------------------------------------------------

    @GetMapping("/estado")
    public ResponseEntity<?> estado() {
        try {
            return ResponseEntity.ok(Map.of(
                    "conectado", true,
                    "bootstrapServers", servicio.bootstrapServers(),
                    "topicos", servicio.listarTopicos().size()));
        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Map.of(
                            "conectado", false,
                            "bootstrapServers", servicio.bootstrapServers(),
                            "error", "Kafka no disponible"));
        }
    }

    @GetMapping("/topicos")
    public ResponseEntity<?> listarTopicos() {
        try {
            return ResponseEntity.ok(servicio.listarTopicos());
        } catch (Exception e) {
            return errorServicio();
        }
    }

    @GetMapping("/topicos/{nombre}")
    public ResponseEntity<?> describirTopico(@PathVariable String nombre) {
        try {
            return ResponseEntity.ok(servicio.describirTopico(nombre));
        } catch (Exception e) {
            return manejarError(e);
        }
    }

    @GetMapping("/topicos/{nombre}/configuracion")
    public ResponseEntity<?> consultarConfiguracion(@PathVariable String nombre) {
        try {
            return ResponseEntity.ok(servicio.consultarConfiguracion(nombre));
        } catch (Exception e) {
            return manejarError(e);
        }
    }

    @GetMapping("/consumidores/estado")
    public ResponseEntity<?> estadoConsumidores() {
        return ResponseEntity.ok(consumidores.estado());
    }

    @PostMapping("/consumidores/pausar")
    public ResponseEntity<?> pausarConsumidores() {
        return ResponseEntity.ok(consumidores.pausar());
    }

    @PostMapping("/consumidores/reanudar")
    public ResponseEntity<?> reanudarConsumidores() {
        return ResponseEntity.ok(consumidores.reanudar());
    }

    @GetMapping("/brokers")
    public ResponseEntity<?> listarBrokers() {
        try {
            return ResponseEntity.ok(servicio.listarBrokers());
        } catch (Exception e) {
            return errorServicio();
        }
    }

    @GetMapping("/grupos")
    public ResponseEntity<?> listarGrupos() {
        try {
            return ResponseEntity.ok(servicio.listarGrupos());
        } catch (Exception e) {
            return errorServicio();
        }
    }

    @GetMapping("/grupos/{grupo}")
    public ResponseEntity<?> describirGrupo(@PathVariable String grupo) {
        try {
            return ResponseEntity.ok(servicio.describirGrupo(grupo));
        } catch (Exception e) {
            return manejarError(e);
        }
    }

    // ------------------------------------------------------------------
    // Escrituras protegidas
    // ------------------------------------------------------------------

    public record CrearTopicoSolicitud(
            String nombre,
            Integer particiones,
            Integer replicas,
            Map<String, String> configuracion) {
    }

    public record RetencionSolicitud(Integer dias) {
    }

    @PostMapping("/topicos")
    public ResponseEntity<?> crearTopico(
            @RequestHeader(value = "X-Admin-Token", required = false) String token,
            @RequestBody CrearTopicoSolicitud solicitud) {

        ResponseEntity<?> denegado = verificarToken(token);
        if (denegado != null) {
            return denegado;
        }
        if (solicitud == null || solicitud.nombre() == null
                || solicitud.particiones() == null || solicitud.replicas() == null) {
            return ResponseEntity.badRequest().body(Map.of(
                    "error", "Debe indicar nombre, particiones y replicas."));
        }
        try {
            Map<String, Object> resultado = servicio.crearTopico(
                    solicitud.nombre(),
                    solicitud.particiones(),
                    solicitud.replicas().shortValue(),
                    solicitud.configuracion());
            return ResponseEntity.status(HttpStatus.CREATED).body(resultado);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        } catch (Exception e) {
            return manejarError(e);
        }
    }

    @DeleteMapping("/topicos/{nombre}")
    public ResponseEntity<?> eliminarTopico(
            @RequestHeader(value = "X-Admin-Token", required = false) String token,
            @PathVariable String nombre) {
        ResponseEntity<?> denegado = verificarToken(token);
        if (denegado != null) {
            return denegado;
        }
        try {
            servicio.eliminarTopico(nombre);
            return ResponseEntity.ok(Map.of(
                    "mensaje", "Topico eliminado",
                    "nombre", nombre));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        } catch (Exception e) {
            return manejarError(e);
        }
    }

    @PutMapping("/topicos/{nombre}/retencion")
    public ResponseEntity<?> modificarRetencion(
            @RequestHeader(value = "X-Admin-Token", required = false) String token,
            @PathVariable String nombre,
            @RequestBody RetencionSolicitud solicitud) {
        ResponseEntity<?> denegado = verificarToken(token);
        if (denegado != null) {
            return denegado;
        }
        if (solicitud == null || solicitud.dias() == null) {
            return ResponseEntity.badRequest().body(Map.of("error", "Debe indicar los dias."));
        }
        try {
            return ResponseEntity.ok(servicio.modificarRetencion(nombre, solicitud.dias()));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        } catch (Exception e) {
            return manejarError(e);
        }
    }

    @PutMapping("/topicos/{nombre}/configuracion")
    public ResponseEntity<?> modificarConfiguracion(
            @RequestHeader(value = "X-Admin-Token", required = false) String token,
            @PathVariable String nombre,
            @RequestBody Map<String, String> cambios) {
        ResponseEntity<?> denegado = verificarToken(token);
        if (denegado != null) {
            return denegado;
        }
        try {
            servicio.modificarConfiguracion(nombre, cambios);
            return ResponseEntity.ok(Map.of(
                    "mensaje", "Configuracion actualizada",
                    "nombre", nombre,
                    "cambios", cambios));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        } catch (Exception e) {
            return manejarError(e);
        }
    }

    public record FailoverSolicitud(String topico, Integer particion) {
    }

    @PostMapping("/failover")
    public ResponseEntity<?> failover(@RequestBody FailoverSolicitud solicitud) {
        if (solicitud == null || solicitud.topico() == null
                || solicitud.particion() == null) {
            return ResponseEntity.badRequest().body(Map.of(
                    "error", "Debe indicar topico y particion."));
        }
        try {
            return ResponseEntity.ok(
                    servicio.failoverLider(solicitud.topico(), solicitud.particion()));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        } catch (IllegalStateException e) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(Map.of("error", e.getMessage()));
        } catch (Exception e) {
            return manejarError(e);
        }
    }

    // ------------------------------------------------------------------
    // Utilidades
    // ------------------------------------------------------------------

    private ResponseEntity<?> verificarToken(String tokenRecibido) {
        if (tokenAdministrativo == null || tokenAdministrativo.isBlank()) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Map.of("error", "La administracion no esta configurada."));
        }
        if (!tokenValido(tokenRecibido)) {
            return ResponseEntity.status(HttpStatus.FORBIDDEN)
                    .body(Map.of("error", "Acceso administrativo no autorizado."));
        }
        return null;
    }

    private boolean tokenValido(String recibido) {
        if (recibido == null) {
            return false;
        }
        return MessageDigest.isEqual(
                tokenAdministrativo.getBytes(StandardCharsets.UTF_8),
                recibido.getBytes(StandardCharsets.UTF_8));
    }

    private ResponseEntity<?> manejarError(Exception e) {
        Throwable causa = e;
        while (causa instanceof ExecutionException && causa.getCause() != null) {
            causa = causa.getCause();
        }
        if (causa instanceof UnknownTopicOrPartitionException) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(Map.of("error", "El topico no existe."));
        }
        if (causa instanceof TopicExistsException) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(Map.of("error", "El topico ya existe."));
        }
        if (causa instanceof InvalidConfigurationException) {
            return ResponseEntity.badRequest()
                    .body(Map.of("error", "Configuracion de topico invalida."));
        }
        return errorServicio();
    }

    private ResponseEntity<?> errorServicio() {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(Map.of("error", "No fue posible completar la operacion en Kafka."));
    }
}
