/*
 * MiniPedidos - Panel de administracion de Apache Kafka.
 * Operaciones: topicos (listar, consultar, crear, eliminar, configuracion,
 * retencion), brokers y consumer groups con lag.
 */
"use strict";

document.addEventListener("DOMContentLoaded", () => {
    if (window.self !== window.top) {
        document.body.classList.add("embed");
    }
    const API = "/api/admin/kafka";

    const formulario = document.getElementById("form-administracion");
    const operacion = document.getElementById("operacion");
    const grupoTopico = document.getElementById("grupo-topico");
    const grupoTopicoNuevo = document.getElementById("grupo-topico-nuevo");
    const grupoParticiones = document.getElementById("grupo-particiones");
    const grupoReplicas = document.getElementById("grupo-replicas");
    const grupoRetencion = document.getElementById("grupo-retencion");
    const grupoGrupo = document.getElementById("grupo-grupo");
    const grupoAutorizacion = document.getElementById("grupo-autorizacion");
    const nombreTopico = document.getElementById("topico");
    const nombreTopicoNuevo = document.getElementById("topico-nuevo");
    const particiones = document.getElementById("particiones");
    const replicas = document.getElementById("replicas");
    const retencion = document.getElementById("retencion");
    const grupoConsumidores = document.getElementById("grupo-consumidores");
    const tokenAdmin = document.getElementById("token-admin");
    const boton = document.getElementById("btn-ejecutar");
    const estado = document.getElementById("estado-operacion");
    const cabecera = document.getElementById("cabecera-tabla");
    const cuerpoTabla = document.getElementById("cuerpo-resultados");
    const detalle = document.getElementById("detalle-resultados");
    const puntoKafka = document.getElementById("punto-kafka");
    const estadoKafka = document.getElementById("estado-kafka");
    const bootstrapServers = document.getElementById("bootstrap-servers");
    const eventosKafka = document.getElementById("eventos-kafka");
    const btnBitacora = document.getElementById("btn-refrescar-bitacora");
    const graficoCanvas = document.getElementById("grafico-eventos");
    const kpiTotal = document.getElementById("kpi-total");
    const kpiProcesados = document.getElementById("kpi-procesados");
    const kpiFallidos = document.getElementById("kpi-fallidos");
    const kpiReintentos = document.getElementById("kpi-reintentos");
    const mapa = document.getElementById("mapa-kafka");
    const mapaBrokers = document.getElementById("mapa-brokers");
    const mapaEstado = document.getElementById("mapa-estado");
    const mapaConsumidorDetalle = document.getElementById("mapa-consumidor-detalle");
    const mapaParticionSelect = document.getElementById("mapa-particion");
    const btnMapaFailover = document.getElementById("btn-mapa-failover");
    const btnMapaConsumidores = document.getElementById("btn-mapa-consumidores");
    let consumidoresPausados = false;
    let consumidoresEpoch = 0;
    const mapaParticiones = new Map();
    const mapaLideresSimulados = new Map();
    let eventosKafkaActuales = [];
    let graficoEventos = null;
    const CARRILES = Array.from({ length: 20 }, (_, i) => (i - 9.5) * 26);
    const PALETA = [
        "#4ade80", "#fbbf24", "#f87171", "#4cc2ff", "#c084fc", "#fb923c",
        "#22d3ee", "#f472b6", "#a3e635", "#2dd4bf", "#818cf8", "#f59e0b",
        "#fb7185", "#34d399", "#a78bfa", "#38bdf8", "#facc15", "#e879f9",
        "#84cc16", "#f97316"
    ];
    const carrilesLibres = CARRILES.map(() => true);
    const slotsParada = new Map();
    /** Eventos publicados mientras el consumidor esta pausado, por topico-particion-offset. */
    const sobresRetenidos = new Map();
    const colaMapa = [];
    let activosMapa = 0;
    let colorSeq = 0;
    let mapaVisible = document.visibilityState !== "hidden";
    let mapaEpoch = 0;

    const OPERACIONES_ESCRITURA = ["crear", "retencion", "eliminar"];

    function actualizarFormulario() {
        const seleccion = operacion.value;
        const esCreacion = seleccion === "crear";
        const esRetencion = seleccion === "retencion";
        const usaTopico = ["consultar", "configuracion", "retencion", "eliminar"]
            .includes(seleccion);

        grupoTopico.hidden = !usaTopico;
        grupoTopicoNuevo.hidden = !esCreacion;
        grupoParticiones.hidden = !esCreacion;
        grupoReplicas.hidden = !esCreacion;
        grupoRetencion.hidden = !esRetencion;
        grupoGrupo.hidden = seleccion !== "grupo";
        grupoAutorizacion.hidden = !OPERACIONES_ESCRITURA.includes(seleccion);

        nombreTopico.required = usaTopico;
        nombreTopicoNuevo.required = esCreacion;
        particiones.required = esCreacion;
        replicas.required = esCreacion;
        retencion.required = esRetencion;
        grupoConsumidores.required = seleccion === "grupo";
        tokenAdmin.required = OPERACIONES_ESCRITURA.includes(seleccion);

        tokenAdmin.value = "";
        cuerpoTabla.replaceChildren();
        detalle.textContent = "";
        estado.className = "";
        estado.textContent = "Operación lista para ejecutar.";
        cabeceraDe("Entidad", "Detalle", "Valor");
    }

    function cabeceraDe(a, b, c) {
        cabecera.replaceChildren();
        for (const texto of [a, b, c]) {
            const th = document.createElement("th");
            th.textContent = texto;
            cabecera.appendChild(th);
        }
    }

    function agregarFila(a, b, c) {
        const fila = document.createElement("tr");
        for (const valor of [a, b, c]) {
            const celda = document.createElement("td");
            celda.textContent = valor === null || valor === undefined ? "—" : String(valor);
            fila.appendChild(celda);
        }
        cuerpoTabla.appendChild(fila);
    }

    async function leerRespuesta(respuesta) {
        const tipo = respuesta.headers.get("Content-Type") || "";
        const datos = tipo.includes("application/json")
            ? await respuesta.json()
            : { error: await respuesta.text() };

        if (!respuesta.ok) {
            let mensaje = `Error HTTP ${respuesta.status}`;
            if (datos && datos.error) {
                mensaje = datos.error;
            } else if (respuesta.status === 404) {
                mensaje = "El tópico o grupo no existe.";
            } else if (respuesta.status === 403) {
                mensaje = "Token administrativo incorrecto.";
            } else if (respuesta.status === 409) {
                mensaje = "El tópico ya existe.";
            } else if (respuesta.status === 503) {
                mensaje = "Kafka no está disponible.";
            }
            throw new Error(mensaje);
        }
        return datos;
    }

    async function consultarGET(ruta) {
        const respuesta = await fetch(ruta, {
            method: "GET",
            headers: { Accept: "application/json" },
            cache: "no-store"
        });
        return leerRespuesta(respuesta);
    }

    function obtenerNombreTopico() {
        const valor = operacion.value === "crear"
            ? nombreTopicoNuevo.value.trim()
            : nombreTopico.value.trim();
        if (!/^[a-zA-Z0-9._-]{1,249}$/.test(valor) || valor === "." || valor === "..") {
            throw new Error("Nombre de tópico no válido.");
        }
        return valor;
    }

    async function cargarTopicos(seleccionar) {
        try {
            const nombres = await consultarGET(`${API}/topicos`);
            const anterior = seleccionar || nombreTopico.value;
            nombreTopico.replaceChildren();

            if (nombres.length === 0) {
                const opcion = document.createElement("option");
                opcion.value = "";
                opcion.textContent = "Sin tópicos disponibles";
                nombreTopico.appendChild(opcion);
                return;
            }

            for (const nombre of nombres) {
                const opcion = document.createElement("option");
                opcion.value = nombre;
                opcion.textContent = nombre;
                nombreTopico.appendChild(opcion);
            }
            if (nombres.includes(anterior)) {
                nombreTopico.value = anterior;
            }
        } catch {
            nombreTopico.replaceChildren();
            const opcion = document.createElement("option");
            opcion.value = "";
            opcion.textContent = "Kafka no disponible";
            nombreTopico.appendChild(opcion);
        }
    }

    function obtenerToken() {
        const token = tokenAdmin.value.trim();
        if (!token) {
            throw new Error("Debe ingresar el token administrativo.");
        }
        return token;
    }

    function validarEntero(valor, minimo, maximo, mensaje) {
        const numero = Number(valor);
        if (!Number.isInteger(numero) || numero < minimo || numero > maximo) {
            throw new Error(mensaje);
        }
        return numero;
    }

    async function crearTopico() {
        const nombre = obtenerNombreTopico();
        const cantidad = validarEntero(particiones.value, 1, 20,
            "Las particiones deben estar entre 1 y 20.");
        const factor = validarEntero(replicas.value, 1, 3,
            "El factor de replicación debe estar entre 1 y 3.");

        const respuesta = await fetch(`${API}/topicos`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                Accept: "application/json",
                "X-Admin-Token": obtenerToken()
            },
            body: JSON.stringify({
                nombre,
                particiones: cantidad,
                replicas: factor
            }),
            cache: "no-store"
        });
        return leerRespuesta(respuesta);
    }

    async function modificarRetencion() {
        const nombre = obtenerNombreTopico();
        const dias = validarEntero(retencion.value, 1, 365,
            "La retención debe estar entre 1 y 365 días.");

        const respuesta = await fetch(`${API}/topicos/${encodeURIComponent(nombre)}/retencion`, {
            method: "PUT",
            headers: {
                "Content-Type": "application/json",
                Accept: "application/json",
                "X-Admin-Token": obtenerToken()
            },
            body: JSON.stringify({ dias }),
            cache: "no-store"
        });
        return leerRespuesta(respuesta);
    }

    async function eliminarTopico() {
        const nombre = obtenerNombreTopico();
        if (!window.confirm(`¿Eliminar el tópico "${nombre}"? Esta acción no se puede deshacer.`)) {
            return null;
        }
        const respuesta = await fetch(`${API}/topicos/${encodeURIComponent(nombre)}`, {
            method: "DELETE",
            headers: {
                Accept: "application/json",
                "X-Admin-Token": obtenerToken()
            },
            cache: "no-store"
        });
        return leerRespuesta(respuesta);
    }

    async function ejecutarOperacion(evento) {
        evento.preventDefault();
        const seleccion = operacion.value;
        if (!formulario.reportValidity()) {
            return;
        }

        boton.disabled = true;
        estado.className = "";
        estado.textContent = OPERACIONES_ESCRITURA.includes(seleccion)
            ? "Modificando Kafka…"
            : "Consultando Kafka…";
        cuerpoTabla.replaceChildren();
        detalle.textContent = "";

        try {
            if (seleccion === "listar") {
                cabeceraDe("Tópico", "Particiones", "Estado");
                const nombres = await consultarGET(`${API}/topicos`);
                for (const nombre of nombres) {
                    agregarFila(nombre, "—", "disponible");
                }
                estado.textContent = `${nombres.length} tópicos encontrados.`;
                detalle.textContent = JSON.stringify(nombres, null, 2);
                await cargarTopicos();
            } else if (seleccion === "consultar") {
                cabeceraDe("Tópico / partición", "Líder · réplicas", "Copias al día (ISR)");
                const datos = await consultarGET(
                    `${API}/topicos/${encodeURIComponent(obtenerNombreTopico())}`);
                for (const p of datos.particiones) {
                    agregarFila(
                        `${datos.nombre} · P${p.particion}`,
                        `Líder ${p.lider} · réplicas ${p.replicas.join(", ")}`,
                        p.isr.join(", "));
                }
                estado.textContent = `${datos.nombre}: ${datos.cantidadParticiones} particiones.`;
                detalle.textContent = JSON.stringify(datos, null, 2);
            } else if (seleccion === "configuracion") {
                cabeceraDe("Tópico", "Configuración", "Valor");
                const nombre = obtenerNombreTopico();
                const datos = await consultarGET(
                    `${API}/topicos/${encodeURIComponent(nombre)}/configuracion`);
                for (const [clave, valor] of Object.entries(datos)) {
                    agregarFila(nombre, clave, valor);
                }
                estado.textContent = `Configuración de ${nombre} consultada.`;
                detalle.textContent = JSON.stringify(datos, null, 2);
            } else if (seleccion === "crear") {
                cabeceraDe("Tópico", "Particiones", "Réplicas");
                const datos = await crearTopico();
                agregarFila(datos.nombre, datos.particiones, datos.replicas);
                estado.textContent = datos.mensaje || `Tópico ${datos.nombre} creado.`;
                detalle.textContent = JSON.stringify(datos, null, 2);
                await cargarTopicos(datos.nombre);
            } else if (seleccion === "retencion") {
                cabeceraDe("Tópico", "Retención", "Milisegundos");
                const datos = await modificarRetencion();
                if (datos) {
                    agregarFila(datos.nombre, `${datos.retencionDias} días`, datos.retencionMs);
                    estado.textContent = datos.mensaje;
                    detalle.textContent = JSON.stringify(datos, null, 2);
                }
            } else if (seleccion === "eliminar") {
                cabeceraDe("Tópico", "Acción", "Resultado");
                const datos = await eliminarTopico();
                if (datos) {
                    agregarFila(datos.nombre, "deleteTopics", datos.mensaje);
                    estado.textContent = datos.mensaje;
                    detalle.textContent = JSON.stringify(datos, null, 2);
                    await cargarTopicos();
                }
            } else if (seleccion === "grupos") {
                cabeceraDe("Grupo", "Estado", "Simple");
                const datos = await consultarGET(`${API}/grupos`);
                for (const g of datos) {
                    agregarFila(g.grupo, g.estado, g.simple ? "sí" : "no");
                }
                estado.textContent = `${datos.length} consumer groups encontrados.`;
                detalle.textContent = JSON.stringify(datos, null, 2);
            } else if (seleccion === "grupo") {
                cabeceraDe("Tópico / partición", "Offset actual / fin", "Lag");
                const grupo = grupoConsumidores.value.trim();
                if (!grupo) {
                    throw new Error("Debe indicar el grupo de consumidores.");
                }
                const datos = await consultarGET(`${API}/grupos/${encodeURIComponent(grupo)}`);
                for (const p of datos.particiones) {
                    agregarFila(
                        `${p.topico} · P${p.particion}`,
                        `${p.currentOffset} / ${p.logEndOffset}`,
                        p.lag);
                }
                estado.textContent = `${grupo}: ${datos.cantidadMiembros} miembro(s), lag total ${datos.lagTotal}.`;
                detalle.textContent = JSON.stringify(datos, null, 2);
            } else if (seleccion === "brokers") {
                cabeceraDe("Broker", "Host", "Rack");
                const datos = await consultarGET(`${API}/brokers`);
                for (const b of datos.brokers) {
                    agregarFila(b.id, `${b.host}:${b.puerto}`, b.rack || "—");
                }
                estado.textContent = `${datos.cantidadBrokers} brokers · controller ${datos.controller} · ${datos.clusterId}`;
                detalle.textContent = JSON.stringify(datos, null, 2);
            }
            estado.className = "mensaje-exito";
        } catch (error) {
            estado.textContent = error.message;
            estado.className = "mensaje-error";
        } finally {
            tokenAdmin.value = "";
            boton.disabled = false;
        }
    }

    function inicializarGrafico() {
        if (!graficoCanvas || typeof Chart === "undefined") return;
        graficoEventos = new Chart(graficoCanvas, {
            type: "doughnut",
            data: {
                labels: ["Procesados", "Fallidos", "Reintentos", "Creados"],
                datasets: [{
                    data: [0, 0, 0, 0],
                    backgroundColor: ["#4ade80", "#f87171", "#fbbf24", "#4cc2ff"],
                    borderColor: "#000",
                    borderWidth: 2
                }]
            },
            options: {
                responsive: true,
                maintainAspectRatio: false,
                cutout: "62%",
                plugins: {
                    legend: {
                        position: "bottom",
                        labels: { color: "#fff", boxWidth: 12 }
                    }
                }
            }
        });
    }

    function actualizarDashboard() {
        const conteo = { procesados: 0, fallidos: 0, reintentos: 0, creados: 0 };

        for (const evento of eventosKafkaActuales) {
            const tipo = String(evento?.datos?.tipoEvento || "").toUpperCase();
            if (tipo === "PEDIDO_PROCESADO") conteo.procesados++;
            else if (tipo === "PEDIDO_ERROR") conteo.fallidos++;
            else if (tipo === "PEDIDO_REINTENTO") conteo.reintentos++;
            else if (tipo === "PEDIDO_CREADO") conteo.creados++;
        }

        const total = conteo.procesados + conteo.fallidos
            + conteo.reintentos + conteo.creados;

        if (kpiTotal) kpiTotal.textContent = String(total);
        if (kpiProcesados) kpiProcesados.textContent = String(conteo.procesados);
        if (kpiFallidos) kpiFallidos.textContent = String(conteo.fallidos);
        if (kpiReintentos) kpiReintentos.textContent = String(conteo.reintentos);

        if (graficoEventos) {
            graficoEventos.data.datasets[0].data = [
                conteo.procesados,
                conteo.fallidos,
                conteo.reintentos,
                conteo.creados
            ];
            graficoEventos.update();
        }
    }

    function esEventoKafka(evento) {
        const tipo = String(evento?.tipo || "").toUpperCase();
        return tipo === "KAFKA_EVENTO_RECIBIDO"
            || tipo === "KAFKA_ALERTA"
            || tipo === "KAFKA_ERROR";
    }

    function crearTarjetaEvento(evento) {
        const datos = evento.datos || {};
        const tarjeta = document.createElement("article");
        tarjeta.className = "evento-kafka";

        const meta = document.createElement("div");
        meta.className = "meta";

        const tipo = document.createElement("span");
        tipo.className = "tipo";
        tipo.textContent = datos.tipoEvento || evento.tipo;
        meta.appendChild(tipo);

        const partes = [];
        if (datos.topico) partes.push(datos.topico);
        if (datos.particion !== undefined) partes.push(`P${datos.particion}`);
        if (datos.offset !== undefined) partes.push(`offset ${datos.offset}`);
        if (datos.clave) partes.push(`clave ${datos.clave}`);
        if (partes.length) {
            const detalle = document.createElement("span");
            detalle.textContent = partes.join(" · ");
            meta.appendChild(detalle);
        }

        const hora = document.createElement("span");
        hora.textContent = new Date(evento.fecha).toLocaleTimeString("es-CL");
        meta.appendChild(hora);

        const mensaje = document.createElement("p");
        mensaje.textContent = evento.mensaje;

        tarjeta.append(meta, mensaje);
        return tarjeta;
    }

    function pintarBitacora(eventos) {
        eventosKafkaActuales = eventos;
        actualizarDashboard();
        if (!eventosKafka) return;
        eventosKafka.replaceChildren();
        if (!eventos.length) {
            const vacio = document.createElement("p");
            vacio.className = "vacio";
            vacio.textContent = "Aún no hay eventos Kafka. Crea un pedido para ver la bitácora.";
            eventosKafka.appendChild(vacio);
            return;
        }
        for (const evento of eventos.slice(0, 30)) {
            eventosKafka.appendChild(crearTarjetaEvento(evento));
        }
    }

    async function cargarBitacora() {
        try {
            const eventos = await consultarGET("/api/eventos");
            pintarBitacora(eventos.filter(esEventoKafka));
        } catch {
            pintarBitacora([]);
        }
    }

    function conectarBitacora() {
        const stream = new EventSource("/api/eventos/stream");
        stream.addEventListener("evento", (evento) => {
            try {
                const dato = JSON.parse(evento.data);
                if (!eventosKafka) return;

                const tipo = String(dato.tipo || "").toUpperCase();
                const datos = dato.datos || {};
                const clave = claveEventoMapa(datos);

                // El productor confirma el mensaje en Kafka. Si los consumidores
                // estan pausados, la carta sale y queda retenida en la particion.
                if (tipo === "KAFKA_PUBLICADO") {
                    if (consumidoresPausados) {
                        encolarEventoMapa(dato, { retenido: true });
                    }
                    return;
                }

                if (!esEventoKafka(dato)) return;

                // Si esa carta ya estaba retenida, se libera en vez de duplicarla.
                if (clave && sobresRetenidos.has(clave)) {
                    sobresRetenidos.delete(clave);
                } else {
                    encolarEventoMapa(dato);
                }

                if (eventosKafka.querySelector(".vacio")) {
                    eventosKafka.replaceChildren();
                }
                eventosKafka.prepend(crearTarjetaEvento(dato));
                eventosKafkaActuales.unshift(dato);
                if (eventosKafkaActuales.length > 200) {
                    eventosKafkaActuales.pop();
                }
                actualizarDashboard();
                while (eventosKafka.children.length > 30) {
                    eventosKafka.lastElementChild.remove();
                }
            } catch {
                // Ignora eventos malformados; el stream sigue activo.
            }
        });
    }

    function slugMapa(texto) {
        return String(texto).replace(/[^a-zA-Z0-9]+/g, "-");
    }

    function claveEventoMapa(datos) {
        if (!datos?.topico || datos.particion === undefined
                || datos.offset === undefined) {
            return null;
        }
        return `${datos.topico}-${datos.particion}-${datos.offset}`;
    }

    function esperar(ms) {
        return new Promise((resolve) => setTimeout(resolve, ms));
    }

    function puntoEnMapa(elemento) {
        if (!elemento || !mapa) return { x: 0, y: 0 };
        const rect = elemento.getBoundingClientRect();
        const base = mapa.getBoundingClientRect();
        return {
            x: rect.left - base.left + rect.width / 2,
            y: rect.top - base.top + rect.height / 2
        };
    }

    function resaltar(elemento, clase = "activo", ms = 1100) {
        if (!elemento) return;
        elemento.classList.add(clase);
        setTimeout(() => elemento.classList.remove(clase), ms);
    }

    function etiquetaTopicoMapa(topico) {
        return topico === "pedidos-creados" ? "creados" : "alertas";
    }

    function pintarChipMapa(chip, p, esLider = true) {
        chip.replaceChildren();
        chip.className = esLider ? "mapa-particion" : "mapa-particion replica";
        chip.id = esLider
            ? `mapa-part-${slugMapa(p.topico)}-${p.particion}`
            : "";
        chip.dataset.topico = p.topico;
        chip.dataset.particion = String(p.particion);

        const nombre = document.createElement("strong");
        nombre.append(document.createTextNode(
            `${etiquetaTopicoMapa(p.topico)} P${p.particion} `));

        if (esLider) {
            const corona = document.createElement("span");
            corona.className = "corona";
            corona.textContent = "👑";
            nombre.append(corona, document.createTextNode(` B${p.lider}`));
        } else {
            nombre.append(document.createTextNode("· réplica"));
        }

        const replicas = Array.isArray(p.replicas)
            ? p.replicas.map((id) => `B${id}`).join(" · ")
            : "—";
        const detalle = document.createElement("small");
        detalle.textContent = esLider
            ? `réplicas ${replicas} · offset ${p.currentOffset}/${p.logEndOffset} · lag ${p.lag}`
            : `líder B${p.lider} · offset ${p.currentOffset}/${p.logEndOffset}`;

        chip.append(nombre, detalle);
    }

    function poblarSelectMapa() {
        if (!mapaParticionSelect) return;
        const anterior = mapaParticionSelect.value;
        mapaParticionSelect.replaceChildren();

        if (!mapaParticiones.size) {
            const opcion = document.createElement("option");
            opcion.value = "";
            opcion.textContent = "Sin particiones";
            mapaParticionSelect.appendChild(opcion);
            return;
        }

        for (const p of mapaParticipacionesOrdenadas()) {
            const opcion = document.createElement("option");
            opcion.value = p.key;
            const replicas = Array.isArray(p.replicas)
                ? p.replicas.map((id) => `B${id}`).join(",")
                : "—";
            opcion.textContent = `${etiquetaTopicoMapa(p.topico)} P${p.particion} · líder B${p.lider} · réplicas ${replicas}`;
            mapaParticionSelect.appendChild(opcion);
        }

        if (mapaParticiones.has(anterior)) {
            mapaParticionSelect.value = anterior;
        }
    }

    function mapaParticipacionesOrdenadas() {
        return Array.from(mapaParticiones.values())
            .sort((a, b) => a.topico.localeCompare(b.topico) || a.particion - b.particion);
    }

    async function cargarEstadoConsumidores() {
        if (!btnMapaConsumidores) return;
        const epoch = consumidoresEpoch;
        let estado;
        try {
            estado = await consultarGET(`${API}/consumidores/estado`);
        } catch {
            return;
        }
        if (epoch !== consumidoresEpoch) return;
        consumidoresPausados = Boolean(estado.pausados);
        btnMapaConsumidores.textContent = consumidoresPausados
            ? "Reanudar consumidores"
            : "Pausar consumidores";
        btnMapaConsumidores.classList.toggle("peligro", consumidoresPausados);
    }

    async function alternarConsumidores() {
        if (!btnMapaConsumidores) return;
        consumidoresEpoch++;
        btnMapaConsumidores.disabled = true;
        const accion = consumidoresPausados ? "reanudar" : "pausar";
        try {
            const respuesta = await fetch(`${API}/consumidores/${accion}`, {
                method: "POST"
            });
            if (!respuesta.ok) {
                throw new Error("No se pudo cambiar el estado de los consumidores.");
            }
            const estado = await respuesta.json();
            consumidoresPausados = Boolean(estado.pausados);
            btnMapaConsumidores.textContent = consumidoresPausados
                ? "Reanudar consumidores"
                : "Pausar consumidores";
            btnMapaConsumidores.classList.toggle("peligro", consumidoresPausados);
            mapaEstado.textContent = consumidoresPausados
                ? "Consumidores pausados: publica eventos y observa cómo crece el lag."
                : "Consumidores reanudados: las cartas retenidas empiezan a salir.";

            if (!consumidoresPausados) {
                // Red de seguridad: si un mensaje no puede procesarse, su carta
                // no debe quedar retenida para siempre.
                setTimeout(() => {
                    sobresRetenidos.clear();
                    setTimeout(cargarMapa, 500);
                }, 12000);
            }

            await cargarMapa();
            setTimeout(cargarMapa, 5000);
        } catch (error) {
            mapaEstado.textContent = error.message;
        } finally {
            btnMapaConsumidores.disabled = false;
        }
    }

    async function ejecutarFailoverReal() {
        if (!mapaParticionSelect) return;
        const key = mapaParticionSelect.value;
        const p = mapaParticiones.get(key);
        if (!p) return;

        const confirmado = window.confirm(
            `Se detendrá kafka${p.lider} durante 15 segundos. ` +
            `Kafka elegirá otra réplica para ${etiquetaTopicoMapa(p.topico)} P${p.particion}. ` +
            `Las demás particiones de ese broker también cambiarán de líder. ¿Continuar?`
        );
        if (!confirmado) return;

        if (btnMapaFailover) btnMapaFailover.disabled = true;
        const liderAnterior = p.lider;
        mapaEstado.textContent = `Deteniendo kafka${liderAnterior}…`;

        try {
            const respuesta = await fetch(`${API}/failover`, {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({
                    topico: p.topico,
                    particion: p.particion
                })
            });
            const datos = await respuesta.json();
            if (!respuesta.ok) {
                throw new Error(datos.error || "No se pudo ejecutar el failover.");
            }

            mapaEstado.textContent = datos.mensaje || "Failover ejecutado";

            let nuevoLider = null;
            for (let intento = 0; intento < 16; intento++) {
                await esperar(1500);
                await cargarMapa();
                const actual = mapaParticiones.get(key)?.lider;
                if (actual && actual !== liderAnterior) {
                    nuevoLider = actual;
                    break;
                }
            }

            if (nuevoLider) {
                const chip = document.getElementById(
                    `mapa-part-${slugMapa(p.topico)}-${p.particion}`);
                const card = document.getElementById(`mapa-broker-${nuevoLider}`);
                resaltar(chip, "activa", 2200);
                resaltar(card, "activo", 2200);
                mapaEstado.textContent = `Failover real: ${etiquetaTopicoMapa(p.topico)} P${p.particion} cambió de líder B${liderAnterior} → B${nuevoLider}`;
            }

            // Cuando el broker vuelve, refrescar el mapa para mostrar los 3 nodos.
            setTimeout(cargarMapa, 17000);
        } catch (error) {
            mapaEstado.textContent = error.message;
        } finally {
            if (btnMapaFailover) btnMapaFailover.disabled = false;
        }
    }

    function simularFailoverMapa() {
        if (!mapaParticionSelect) return;
        const key = mapaParticionSelect.value;
        const p = mapaParticiones.get(key);
        if (!p || !Array.isArray(p.replicas) || p.replicas.length < 2) return;

        const actual = p.replicas.indexOf(p.lider);
        const nuevo = p.replicas[(actual + 1) % p.replicas.length];
        if (nuevo === p.lider) return;

        const anterior = p.lider;
        p.lider = nuevo;
        mapaLideresSimulados.set(key, nuevo);

        const chip = document.getElementById(
            `mapa-part-${slugMapa(p.topico)}-${p.particion}`);
        const nuevoBroker = document.getElementById(`mapa-broker-${nuevo}`);
        if (chip && nuevoBroker) {
            nuevoBroker.appendChild(chip);
            pintarChipMapa(chip, p);
            chip.classList.add("failover");
            setTimeout(() => chip.classList.remove("failover"), 1600);
        }

        resaltar(nuevoBroker, "activo", 1400);
        poblarSelectMapa();
        mapaParticionSelect.value = key;
        mapaEstado.textContent = `Simulación: ${etiquetaTopicoMapa(p.topico)} P${p.particion} cambió de líder B${anterior} → B${nuevo}`;
    }

    async function cargarMapa() {
        if (!mapaBrokers) return;
        if (mapa?.querySelector(".mapa-sobre") && !consumidoresPausados) {
            mapaEstado.textContent = "Animando eventos…";
            return;
        }

        mapaEstado.textContent = "Cargando mapa…";

        const epochConsumidores = consumidoresEpoch;
        const [brokers, creados, alertas, grupoCreados, grupoAlertas, estadoConsumidores] = await Promise.all([
            consultarGET(`${API}/brokers`).catch(() => null),
            consultarGET(`${API}/topicos/pedidos-creados`).catch(() => null),
            consultarGET(`${API}/topicos/pedidos-alertas`).catch(() => null),
            consultarGET(`${API}/grupos/minipedidos-kafka-consumidores`).catch(() => null),
            consultarGET(`${API}/grupos/minipedidos-alertas-consumidores`).catch(() => null),
            consultarGET(`${API}/consumidores/estado`).catch(() => null)
        ]);

        if (estadoConsumidores && epochConsumidores === consumidoresEpoch) {
            consumidoresPausados = Boolean(estadoConsumidores.pausados);
            if (btnMapaConsumidores) {
                btnMapaConsumidores.textContent = consumidoresPausados
                    ? "Reanudar consumidores"
                    : "Pausar consumidores";
                btnMapaConsumidores.classList.toggle("peligro", consumidoresPausados);
            }
        }

        if (!brokers || !Array.isArray(brokers.brokers)) {
            mapaBrokers.textContent = "Kafka no disponible";
            mapaEstado.textContent = "Sin datos";
            return;
        }

        const offsets = new Map();
        for (const grupo of [grupoCreados, grupoAlertas]) {
            if (!grupo?.particiones) continue;
            for (const p of grupo.particiones) {
                offsets.set(`${p.topico}|${p.particion}`, p);
            }
        }

        const idsEsperados = [1, 2, 3];
        const vivos = new Map(brokers.brokers.map((b) => [b.id, b]));
        const brokersList = idsEsperados.map((id) => vivos.get(id)
            || { id, host: "—", puerto: null, detenido: true });
        const porBroker = new Map(idsEsperados.map((id) => [id, []]));
        const replicasPorBroker = new Map(idsEsperados.map((id) => [id, []]));

        for (const t of [
            { nombre: "pedidos-creados", datos: creados },
            { nombre: "pedidos-alertas", datos: alertas }
        ]) {
            if (!t.datos?.particiones) continue;
            for (const p of t.datos.particiones) {
                const key = `${t.nombre}|${p.particion}`;
                const off = offsets.get(key) || {};
                const lider = mapaLideresSimulados.get(key) ?? p.lider;
                const liderVivo = vivos.has(lider);
                const item = {
                    ...p,
                    key,
                    lider,
                    liderVivo,
                    topico: t.nombre,
                    currentOffset: off.currentOffset ?? 0,
                    logEndOffset: off.logEndOffset ?? 0,
                    lag: off.lag ?? 0
                };
                mapaParticiones.set(key, item);

                if (liderVivo) {
                    const lista = porBroker.get(lider);
                    if (lista) lista.push(item);
                }

                for (const replicaId of item.replicas || []) {
                    if (replicaId === lider) {
                        // Si el lider esta detenido, se muestra igual como copia gris.
                        if (!liderVivo) {
                            replicasPorBroker.get(replicaId)?.push(item);
                        }
                        continue;
                    }
                    replicasPorBroker.get(replicaId)?.push(item);
                }
            }
        }

        mapaBrokers.replaceChildren();

        for (const broker of brokersList) {
            const detenido = !vivos.has(broker.id);
            const card = document.createElement("section");
            card.className = detenido ? "mapa-broker detenido" : "mapa-broker";
            card.id = `mapa-broker-${broker.id}`;

            const titulo = document.createElement("h4");
            titulo.textContent = `Broker ${broker.id}`;
            if (detenido) {
                const badge = document.createElement("span");
                badge.className = "detenido-badge";
                badge.textContent = "DETENIDO";
                titulo.appendChild(badge);
            } else if (brokers.controller === broker.id) {
                const badge = document.createElement("span");
                badge.className = "controller";
                badge.textContent = "controller";
                titulo.appendChild(badge);
            }
            card.appendChild(titulo);

            const lideradas = (porBroker.get(broker.id) || [])
                .sort((a, b) => a.topico.localeCompare(b.topico) || a.particion - b.particion);
            const replicas = (replicasPorBroker.get(broker.id) || [])
                .sort((a, b) => a.topico.localeCompare(b.topico) || a.particion - b.particion);

            if (!lideradas.length && !replicas.length) {
                const vacio = document.createElement("small");
                vacio.textContent = "Sin datos";
                card.appendChild(vacio);
            }

            for (const p of lideradas) {
                const chip = document.createElement("div");
                pintarChipMapa(chip, p, true);
                card.appendChild(chip);
            }

            if (replicas.length) {
                const subtitulo = document.createElement("small");
                subtitulo.className = "mapa-subtitulo";
                subtitulo.textContent = "Réplicas (sin corona)";
                card.appendChild(subtitulo);
            }

            for (const p of replicas) {
                const chip = document.createElement("div");
                pintarChipMapa(chip, p, false);
                card.appendChild(chip);
            }

            mapaBrokers.appendChild(card);
        }

        const miembros = (grupoCreados?.cantidadMiembros || 0)
            + (grupoAlertas?.cantidadMiembros || 0);
        const lagTotal = Array.from(mapaParticiones.values())
            .reduce((total, p) => total + (p.lag || 0), 0);
        if (mapaConsumidorDetalle) {
            mapaConsumidorDetalle.textContent = consumidoresPausados
                ? `pausados · lag ${lagTotal}`
                : `${miembros} consumidores · 2 grupos · lag ${lagTotal}`;
        }
        poblarSelectMapa();
        mapaEstado.textContent = "Mapa actualizado";
    }

    function colorSiguiente() {
        const color = PALETA[colorSeq % PALETA.length];
        colorSeq++;
        return color;
    }

    function crearSobre(color) {
        const sobre = document.createElement("div");
        sobre.className = "mapa-sobre entrando";
        sobre.style.color = color;
        sobre.innerHTML = `
            <svg viewBox="0 0 64 48" xmlns="http://www.w3.org/2000/svg">
              <rect x="2" y="5" width="60" height="38" rx="4" fill="currentColor"/>
              <path d="M2 9 L32 28 L62 9" fill="rgba(0,0,0,.18)"
                    stroke="rgba(0,0,0,.28)" stroke-width="2" stroke-linejoin="round"/>
              <path d="M2 41 L23 24" fill="none" stroke="rgba(0,0,0,.28)" stroke-width="2"/>
              <path d="M62 41 L41 24" fill="none" stroke="rgba(0,0,0,.28)" stroke-width="2"/>
            </svg>`;
        mapa.appendChild(sobre);
        setTimeout(() => sobre.classList.remove("entrando"), 380);
        return sobre;
    }

    function moverSobre(sobre, elemento, lane = 0, offsetX = 0, velocidad = 0.28) {
        const destino = puntoEnMapa(elemento);
        destino.x += offsetX;
        destino.y += lane;
        const actualX = parseFloat(sobre.style.left) || destino.x;
        const actualY = parseFloat(sobre.style.top) || destino.y;
        const distancia = Math.hypot(destino.x - actualX, destino.y - actualY);
        const ms = Math.max(900, distancia / velocidad);
        const inicio = performance.now();

        return new Promise((resolve) => {
            function paso(ahora) {
                const p = Math.min(1, (ahora - inicio) / ms);
                sobre.style.left = `${actualX + (destino.x - actualX) * p}px`;
                sobre.style.top = `${actualY + (destino.y - actualY) * p}px`;
                if (p < 1) {
                    requestAnimationFrame(paso);
                } else {
                    resolve();
                }
            }
            requestAnimationFrame(paso);
        });
    }

    function tomarSlotParada(chipId) {
        const slots = slotsParada.get(chipId)
            || [false, false, false, false, false, false, false, false, false, false];
        const indice = slots.findIndex((ocupado) => !ocupado);
        if (indice === -1) return 0;
        slots[indice] = true;
        slotsParada.set(chipId, slots);
        return indice;
    }

    function liberarSlotParada(chipId, indice) {
        const slots = slotsParada.get(chipId);
        if (!slots) return;
        slots[indice] = false;
        if (slots.every((ocupado) => !ocupado)) {
            slotsParada.delete(chipId);
        }
    }

    function mapaEstaVisible() {
        return document.visibilityState !== "hidden"
            && Boolean(mapa)
            && mapa.getBoundingClientRect().width > 0;
    }

    function ocultarMapa() {
        if (!mapaVisible) return;
        mapaVisible = false;
        mapaEpoch++;
        mapa?.querySelectorAll(".mapa-sobre").forEach((sobre) => sobre.remove());
        carrilesLibres.fill(true);
        slotsParada.clear();
        sobresRetenidos.clear();
        activosMapa = 0;
    }

    function mostrarMapa() {
        if (mapaVisible || !mapaEstaVisible()) return;
        mapaVisible = true;
        procesarColaMapa();
    }

    async function animarEventoMapa(evento, epoch) {
        if (!mapa || !mapaEstaVisible() || epoch !== mapaEpoch) return;

        const indiceCarril = carrilesLibres.findIndex(Boolean);
        if (indiceCarril === -1) return;

        carrilesLibres[indiceCarril] = false;
        const lane = CARRILES[indiceCarril];
        const sobre = crearSobre(colorSiguiente());

        const productor = document.getElementById("mapa-productor");
        const consumidor = document.getElementById("mapa-consumidor");
        const chip = document.getElementById(
            `mapa-part-${slugMapa(evento.topico)}-${evento.particion}`);
        const broker = chip?.closest(".mapa-broker")
            || document.getElementById("mapa-cluster");
        const parada = chip || broker;
        let slot = null;

        try {
            if (!productor || !consumidor || !parada) return;

            if (chip) {
                slot = tomarSlotParada(chip.id);
            }
            const offsetX = slot === null ? 0 : (slot - 4.5) * 26;

            const inicio = puntoEnMapa(productor);
            sobre.style.left = `${inicio.x}px`;
            sobre.style.top = `${inicio.y + lane}px`;

            resaltar(productor, "activo", 900);
            mapaEstado.textContent = `${evento.tipo || "Evento"} · ${evento.topico} P${evento.particion} · ${activosMapa + 1} en vuelo`;

            await esperar(220);
            if (epoch !== mapaEpoch) return;

            // Va directo del productor a su lugar en la partición.
            await moverSobre(sobre, parada, 0, offsetX);
            if (epoch !== mapaEpoch) return;

            if (chip) {
                sobre.classList.add("detenido");
                resaltar(chip, "activa", 3600);
            }

            mapaEstado.textContent = `${evento.tipo || "Evento"} · ${evento.topico} P${evento.particion} · detenido 3 s en la partición`;

            await esperar(3200);
            if (epoch !== mapaEpoch) return;

            if (evento.retenido && evento.clave) {
                sobre.classList.add("retenido");
                mapaEstado.textContent = `${evento.tipo || "Evento"} · ${evento.topico} P${evento.particion} · retenido (consumidores pausados)`;
                while (sobresRetenidos.has(evento.clave)
                        && epoch === mapaEpoch
                        && mapaEstaVisible()) {
                    await esperar(300);
                }
            }

            sobre.classList.remove("retenido");
            sobre.classList.remove("detenido");

            await moverSobre(sobre, consumidor, lane);
            if (epoch !== mapaEpoch) return;
            resaltar(consumidor, "activo", 900);
            mapaEstado.textContent = `${evento.tipo || "Evento"} · ${evento.topico} P${evento.particion} · offset ${evento.offset ?? "?"}`;

            sobre.classList.add("saliendo");
            await esperar(420);
        } finally {
            sobre.remove();
            if (epoch === mapaEpoch) {
                if (chip && slot !== null) {
                    liberarSlotParada(chip.id, slot);
                }
                carrilesLibres[indiceCarril] = true;
            }
        }
    }

    function procesarColaMapa() {
        if (!mapaEstaVisible()) return;
        const epoch = mapaEpoch;
        while (activosMapa < CARRILES.length && colaMapa.length) {
            const evento = colaMapa.shift();
            activosMapa++;
            animarEventoMapa(evento, epoch)
                .catch(() => {})
                .finally(() => {
                    if (epoch === mapaEpoch) {
                        activosMapa--;
                        procesarColaMapa();
                    }
                });
        }
    }

    function encolarEventoMapa(evento, opciones = {}) {
        const datos = evento?.datos || {};
        if (!datos.topico || datos.particion === undefined) return;

        const clave = claveEventoMapa(datos);
        const retenido = Boolean(opciones.retenido && clave);
        if (retenido) {
            sobresRetenidos.set(clave, true);
        }

        colaMapa.push({
            topico: datos.topico,
            particion: Number(datos.particion),
            offset: datos.offset,
            tipo: datos.tipoEvento || evento.tipo,
            clave,
            retenido
        });
        if (colaMapa.length > 60) {
            colaMapa.shift();
        }
        procesarColaMapa();
    }

    async function cargarEstado() {
        try {
            const datos = await consultarGET(`${API}/estado`);
            puntoKafka.className = datos.conectado ? "punto ok" : "punto error";
            estadoKafka.textContent = datos.conectado
                ? `Kafka conectado · ${datos.topicos} tópicos`
                : "Kafka no disponible";
            bootstrapServers.textContent = datos.bootstrapServers;
        } catch (error) {
            puntoKafka.className = "punto error";
            estadoKafka.textContent = "Kafka no disponible";
        }
    }

    operacion.addEventListener("change", actualizarFormulario);
    formulario.addEventListener("submit", ejecutarOperacion);
    btnBitacora?.addEventListener("click", cargarBitacora);
    document.getElementById("btn-mapa-refrescar")?.addEventListener("click", cargarMapa);
    btnMapaFailover?.addEventListener("click", ejecutarFailoverReal);
    btnMapaConsumidores?.addEventListener("click", alternarConsumidores);
    document.getElementById("btn-mapa-prueba")?.addEventListener("click", async () => {
        try {
            mapaEstado.textContent = "Enviando pedido de prueba…";
            await fetch("/api/kafka/prueba", {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({
                    cliente: "Mapa",
                    producto: "Evento de prueba",
                    cantidad: 1
                })
            });
            mapaEstado.textContent = "Evento enviado; esperando animación…";
        } catch {
            mapaEstado.textContent = "No se pudo enviar el evento";
        }
    });
    const linkKafkaUI = document.getElementById("link-kafka-ui-admin");
    const linkRabbitUI = document.getElementById("link-rabbit-ui-admin");
    if (linkKafkaUI) linkKafkaUI.href = `http://${location.hostname}:8081`;
    if (linkRabbitUI) linkRabbitUI.href = `http://${location.hostname}:15672`;
    actualizarFormulario();
    cargarEstado();
    cargarTopicos();
    inicializarGrafico();
    cargarBitacora();
    conectarBitacora();
    cargarMapa();
    cargarEstadoConsumidores();
    document.addEventListener("visibilitychange", () => {
        if (document.visibilityState === "hidden") {
            ocultarMapa();
        } else {
            mostrarMapa();
        }
    });
    setInterval(() => {
        if (mapaEstaVisible()) {
            mostrarMapa();
        } else {
            ocultarMapa();
        }
    }, 1000);
});
