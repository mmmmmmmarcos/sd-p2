import java.net.InetSocketAddress;
import java.net.Socket;
import java.security.GeneralSecurityException;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TopicExistsException;

/**
 * WM_Central: nucleo del sistema WaterManagement (Release 2).
 *
 * Uso: java WM_Central <puerto_sockets> <ip_broker:puerto> [puerto_api] [ruta_bd] [url_registry]
 *
 *  - Servidor de sockets TLS concurrente (un HiloServidor por monitor). Los monitores se autentican con la
 *    credencial que les dio WM_Registry y reciben la clave de cifrado simetrico UNICA de su WS.
 *  - Consumidor Kafka de peticiones (FO / WS) y eventos de las WS (inicio, telemetria, fin). Todo lo que
 *    envian las WS llega cifrado con AES-256-GCM (sobre CIF#idWS#...): lo que no se puede descifrar se descarta.
 *  - Productor Kafka de ordenes cifradas a las WS, notificaciones a los FO y estado de la red (latido de Central).
 *  - API_Central (REST/JSON) para el Front y para WM_W (alertas climaticas).
 *  - Revocacion de claves ("restaurar claves"), registro de auditoria y persistencia en SQLite.
 *  - Consola: REVOCAR <ws>, BLOQUEAR <ws>, ACTIVAR <ws>, AUDITORIA, AYUDA (si se lanza con teclado).
 */
public class WM_Central {
    // Topics Kafka
    static final String T_PETICIONES = "peticiones-riego";   // FO / WS  -> Central
    static final String T_ORDENES = "ordenes-ws";              // Central  -> WS (cifradas)
    static final String T_EVENTOS = "eventos-ws";              // WS       -> Central (cifrados)
    static final String T_NOTIF = "notificaciones-fo";         // Central  -> FO (key = id operario)
    static final String T_RED = "estado-red";                  // Central  -> todos (latido + estado de las WS)

    static final long PETICION_CADUCADA_MS = 30_000;
    static final long PENDIENTE_TIMEOUT_MS = 10_000;
    /** Un AUTH para una WS cuyo monitor envio latido hace menos de esto se considera un monitor duplicado. */
    static final long MONITOR_DUPLICADO_MS = 3_000;

    static final Object LOCK = new Object();
    static final Map<String, EstacionWS> estaciones = new TreeMap<>();
    static GestorBD bd;
    static volatile KafkaProducer<String, String> productor;   // null hasta que el broker sea accesible
    /** IDs de WS y operarios: sin '#', ',', ';' ni espacios, que romperian los mensajes (p.ej. estado-red). */
    static final java.util.regex.Pattern ID_VALIDO = java.util.regex.Pattern.compile("[A-Za-z0-9_-]{1,32}");

    static boolean idValido(String id) {
        return id != null && ID_VALIDO.matcher(id).matches();
    }
    static volatile boolean kafkaOk = false;
    static volatile boolean registryOk = false;
    static volatile long ultimaSyncRegistry = 0;
    static volatile long ultimoContactoClima = 0;   // ultima llamada de WM_W a API_Central
    static volatile boolean panelSucio = true;
    static String broker;
    static final long arranque = System.currentTimeMillis();
    static final Deque<String> registro = new ArrayDeque<>();
    private static final DateTimeFormatter HORA = DateTimeFormatter.ofPattern("HH:mm:ss");
    private static final DateTimeFormatter FECHA = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    public static void main(String[] args) throws Exception {
        System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", "error");
        String uso = "Uso: java WM_Central <puerto_sockets> <ip_broker:puerto> [puerto_api] [ruta_bd] [url_registry]";
        if (args.length < 2) {
            System.out.println(uso);
            System.exit(1);
        }
        int puertoSockets, puertoHttp;
        try {
            puertoSockets = Integer.parseInt(args[0].trim());
            puertoHttp = args.length >= 3 ? Integer.parseInt(args[2].trim()) : 8000;
        } catch (NumberFormatException e) {
            System.out.println("Puerto no valido (" + e.getMessage() + ").");
            System.out.println(uso);
            System.exit(1);
            return;
        }
        broker = args[1];
        String rutaBD = args.length >= 4 ? args[3] : "riego_sd.db";
        String urlRegistry = args.length >= 5 ? args[4] : Seguridad.env("WM_REGISTRY", "https://localhost:8443");

        System.out.println("==============================================================");
        System.out.println("  WM_CENTRAL  -  WaterManagement (Release 2)");
        System.out.println("  Sockets TLS monitores: " + puertoSockets + " | Kafka: " + broker
                + " | API_Central: " + puertoHttp);
        System.out.println("  BD: " + rutaBD + " | WM_Registry: " + urlRegistry);
        System.out.println("==============================================================");

        // 1. Base de datos: WS conocidas (todas DESCONECTADAS hasta que conecten) y sus claves simetricas
        bd = new GestorBD(rutaBD);
        Auditoria.configurar(rutaBD);
        Map<String, String[]> claves = bd.cargarClaves();
        for (String[] f : bd.cargarEstaciones()) {
            // WS registradas antes de validar los IDs: con ',' o ';' romperian el mensaje estado-red
            if (!idValido(f[0])) {
                log("[SQLITE] AVISO: se ignora la WS '" + f[0] + "' de la BD: ID no valido (solo letras, numeros, '-' y '_')");
                continue;
            }
            EstacionWS e = new EstacionWS(f[0], f[1]);
            e.bloqueada = "1".equals(f[2]);
            e.litrosTotales = Double.parseDouble(f[3]);
            String[] k = claves.get(e.id);
            if (k != null) { e.clave = k[0]; e.fechaClave = k[1]; }
            estaciones.put(e.id, e);
        }
        log("[SQLITE] " + estaciones.size() + " WS cargadas de la BD (estado inicial: DESCONECTADA). "
                + "Se sincronizan con WM_Registry cada 3 s.");
        auditar(Auditoria.INFO, "CENTRAL_ARRANQUE", "WM_Central", "", "WM_Central arrancada (sockets TLS " + puertoSockets
                + ", API_Central " + puertoHttp + ", Kafka " + broker + ")");

        // 2. Seguridad: TLS para los monitores y cliente HTTPS para WM_Registry (falla si no estan los certificados)
        SSLContext tls = Seguridad.contextoServidor();
        ClienteRegistry.configurar(urlRegistry);
        imprimirPanel();

        // 3. Kafka
        crearTopics(broker);
        // En otro hilo: si el broker no resuelve, la Central sigue atendiendo monitores y panel mientras reintenta
        hilo("kafka-productor", () -> productor = KafkaUtil.crearProductor(broker, WM_Central::log));
        hilo("kafka-consumidor", () -> bucleConsumidor(broker));
        hilo("latido-central", WM_Central::bucleLatido);
        hilo("registry-sync", WM_Central::bucleRegistry);
        hilo("consola", WM_Central::consola);

        // 4. API_Central (REST) para el Front y WM_W
        ApiCentral.arrancar(puertoHttp);

        // 5. Servidor de sockets TLS concurrente para los monitores
        try (SSLServerSocket servidor = (SSLServerSocket) tls.getServerSocketFactory().createServerSocket()) {
            servidor.setReuseAddress(true);
            servidor.bind(new InetSocketAddress(puertoSockets));
            log("[SOCKET] Escuchando monitores (TLS: " + String.join(", ", servidor.getEnabledProtocols())
                    + ") en el puerto " + puertoSockets);
            while (true) {
                Socket s = servidor.accept();
                new HiloServidor(s).start();
            }
        }
    }

    // ------------------------------------------------------------------ socket / monitores

    /** Autentica la WS con la credencial de WM_Registry. Devuelve "OK#estado#claveAES" o "KO#motivo". */
    static String autenticar(String id, String credencial, HiloServidor hilo, String origen) {
        if (!idValido(id)) {
            auditar(Auditoria.AVISO, "AUTH_KO", "desconocido", origen, "Autenticacion DENEGADA: ID de WS no valido '" + id + "'");
            return "KO#ID de WS no valido (solo letras, numeros, '-' y '_', max. 32)";
        }
        if (credencial.isEmpty()) {
            auditar(Auditoria.AVISO, "AUTH_KO", id, origen, "Autenticacion DENEGADA a " + id
                    + ": no presenta credenciales (no se ha dado de alta en WM_Registry)");
            return "KO#" + id + " no esta registrada en WM_Registry: date de alta para obtener credenciales";
        }
        Map<String, Object> v = ClienteRegistry.verificar(id, credencial);   // fuera del LOCK: llamada de red
        if (!Json.bool(v, "valida")) {
            String motivo = Json.str(v, "motivo", "credencial no valida");
            if (Json.bool(v, "sinRegistry")) {
                // No es un rechazo: el monitor debe reintentar mas tarde, no darse por denegado
                auditar(Auditoria.ERROR, "AUTH_TEMPORAL", id, origen, "No se puede autenticar a " + id + ": " + motivo);
                return "TEMPORAL#" + motivo;
            }
            boolean caducada = Json.bool(v, "caducada");
            auditar(Auditoria.AVISO, caducada ? "TOKEN_CADUCADO" : "AUTH_KO", id, origen, "Autenticacion DENEGADA a " + id + ": " + motivo);
            return "KO#" + motivo.replace('#', ' ');
        }
        synchronized (LOCK) {
            EstacionWS e = estaciones.get(id);
            if (e == null) {   // registrada hace un momento: la sincronizacion con el Registry aun no la ha traido
                e = new EstacionWS(id, limpiar(Json.str(v, "ubicacion", id)));
                e.fechaAlta = Json.str(v, "fechaAlta", "");
                e.litrosTotales = bd.litrosTotales(id);
                estaciones.put(id, e);
                bd.registrarEstacion(id, e.ubicacion);
            }
            if (e.monitor != null && e.monitor != hilo) {
                // Si el monitor actual sigue enviando latidos, el nuevo es un DUPLICADO (mismo ID en otra ventana/PC)
                if (System.currentTimeMillis() - e.ultimoLatido < MONITOR_DUPLICADO_MS) {
                    auditar(Auditoria.AVISO, "AUTH_DUPLICADO", id, origen, "Autenticacion DENEGADA: " + id
                            + " ya tiene un monitor activo; se rechaza el duplicado");
                    return "KO#" + id + " ya tiene un monitor conectado (cierra el otro o usa otro ID)";
                }
                log("[AUTH] " + id + " reconecta: se sustituye la conexion anterior del monitor");
                HiloServidor viejo = e.monitor;
                e.monitor = null;
                viejo.cerrar();
            }
            e.monitor = hilo;
            e.ultimoLatido = System.currentTimeMillis();
            e.salud = ""; // desconocida hasta el primer HEALTH
            e.ipMonitor = origen;
            boolean eraRevocada = e.claveRevocada;
            e.claveRevocada = false;
            if (e.clave == null) {
                // Clave simetrica UNICA por WS. Se conserva entre reconexiones hasta que la Central la revoque.
                e.clave = Seguridad.nuevaClaveAES();
                e.fechaClave = ahora();
                bd.guardarClave(id, e.clave, e.fechaClave);
                auditar(Auditoria.INFO, "CLAVE_EMITIDA", id, origen, "Nueva clave AES-256 para " + id + " (huella "
                        + Seguridad.huella(e.clave) + ")" + (eraRevocada ? " tras la revocacion de la anterior" : ""));
            }
            actualizar(e);
            auditar(Auditoria.INFO, "AUTH_OK", id, origen, id + " (" + e.ubicacion
                    + ") autenticada con sus credenciales de WM_Registry" + (Json.str(v, "caduca", "").isEmpty() ? ""
                    : " (credencial valida hasta " + Json.str(v, "caduca", "") + ")") + ". Token: " + Seguridad.huella(e.clave));
            return "OK#" + e.estadoParaMonitor() + "#" + e.clave;
        }
    }

    /** Latido del monitor con la salud del engine CIFRADA con la clave de la WS. Devuelve "OK#estado" o "KO#...". */
    static String latido(String id, HiloServidor hilo, String saludCifrada) {
        synchronized (LOCK) {
            EstacionWS e = estaciones.get(id);
            if (e == null || e.monitor != hilo) return "KO#Sesion no valida";
            if (e.clave == null) return "KO#CLAVE_REVOCADA";
            String salud;
            try {
                salud = Seguridad.descifrar(e.clave, saludCifrada, id);
            } catch (GeneralSecurityException ex) {
                auditar(Auditoria.ERROR, "CIFRADO_KO", id, e.ipMonitor, "Latido de " + id
                        + " no descifrable con su clave (clave antigua o mensaje manipulado): sesion cerrada");
                return "KO#CLAVE_NO_VALIDA";
            }
            // Salud desconocida: no podemos garantizar que la WS este bien -> se trata como averia
            if (!EstacionWS.saludValida(salud)) salud = EstacionWS.SALUD_ENGINE_KO;
            e.ultimoLatido = System.currentTimeMillis();
            String anterior = e.salud;
            e.salud = salud;
            if (!anterior.isEmpty() && !salud.equals(anterior)) {
                switch (salud) {
                    case EstacionWS.SALUD_FUGA:
                        auditar(Auditoria.ERROR, "FUGA", id, e.ipMonitor, id + ": FUGA detectada por el monitor"); break;
                    case EstacionWS.SALUD_ENGINE_KO:
                        auditar(Auditoria.ERROR, "AVERIA", id, e.ipMonitor, id + ": el engine no responde (AVERIADA)"); break;
                    default:
                        if (EstacionWS.SALUD_FUGA.equals(anterior) || EstacionWS.SALUD_ENGINE_KO.equals(anterior))
                            auditar(Auditoria.INFO, "AVERIA_RESUELTA", id, e.ipMonitor, id + ": averia resuelta, engine OK");
                }
                // Averia durante un riego -> avisar al operario
                if ((EstacionWS.SALUD_ENGINE_KO.equals(salud)) && e.tieneRiego()) {
                    notificar(e.operario, e.idRiego, "ERROR", "AVERIA en " + id
                            + " durante su riego (engine caido). Recibira el resumen cuando la WS se recupere.");
                }
            }
            recalcular(e);   // llega cada segundo: solo redibuja el panel si el estado ha cambiado
            return "OK#" + e.estadoParaMonitor();
        }
    }

    static void monitorDesconectado(String id, HiloServidor hilo) {
        synchronized (LOCK) {
            EstacionWS e = estaciones.get(id);
            if (e == null || e.monitor != hilo) return; // ya habia sido sustituido por otra conexion
            e.monitor = null;
            auditar(Auditoria.AVISO, "MONITOR_DESCONECTADO", id, e.ipMonitor, id
                    + (e.claveRevocada ? " desconectada tras la revocacion de sus claves" : " DESCONECTADA (sin mensajes de vida del monitor)"));
            if (e.tieneRiego()) {
                notificar(e.operario, e.idRiego, "ERROR", id + " se ha desconectado de WM_Central durante su riego.");
            }
            actualizar(e);
        }
    }

    /**
     * "Restaurar claves": borra la clave simetrica de la WS. Queda FUERA DE SERVICIO: sus mensajes ya no se pueden
     * descifrar y su monitor debe re-autenticarse (opcion A) para recibir una clave nueva.
     * Devuelve el resultado o null si la WS no existe.
     */
    static String revocarClave(String id, String actor, String origen) {
        synchronized (LOCK) {
            EstacionWS e = estaciones.get(id);
            if (e == null) return null;
            if (e.clave == null) {
                return id + ": no tiene claves vigentes" + (e.claveRevocada ? " (ya revocadas, falta que su monitor se re-autentique)" : "");
            }
            if (e.tieneRiego()) {
                // La orden de parada aun va cifrada con la clave antigua (la ultima que el engine sabe usar).
                // La Central cierra el riego con la ultima telemetria: el FIN del engine ya no se podra descifrar.
                enviarOrden(id, "PARAR#" + id + "#CLAVE_REVOCADA");
                cerrarRiego(e, "CLAVE_REVOCADA");
            }
            String huella = Seguridad.huella(e.clave);
            e.clave = null;
            e.fechaClave = "";
            e.claveRevocada = true;
            bd.borrarClave(id);
            auditar(Auditoria.AVISO, "CLAVE_REVOCADA", actor, origen, "Claves de " + id + " (huella " + huella
                    + ") REVOCADAS: fuera de servicio hasta que su monitor se re-autentique");
            actualizar(e);
            return "Claves de " + id + " revocadas: queda fuera de servicio hasta que su monitor se re-autentique (opcion A del monitor).";
        }
    }

    /** Cierra en la Central un riego que la WS ya no podra notificar (clave revocada, baja...). Llamar con LOCK. */
    static void cerrarRiego(EstacionWS e, String motivo) {
        if (!e.tieneRiego()) return;
        String idR = e.idRiego;
        boolean nuevo = bd.guardarRiego(idR, e.id, e.operario, e.segundos, e.volumen, motivo);
        finalizados.add(idR);
        if (finalizados.size() > 500) finalizados.remove(finalizados.iterator().next());
        if (nuevo) {
            e.litrosTotales += e.volumen;
            auditar(Auditoria.INFO, "RIEGO_FIN", e.operario, "", String.format(Locale.ROOT,
                    "%s FINALIZADO por la Central (%s) | %d s | %.2f L", e.id, motivo, e.segundos, e.volumen));
            notificar(e.operario, idR, "FIN", String.format(Locale.ROOT,
                    "RESUMEN riego en %s | Motivo: %s | Duracion: %d s | Volumen total: %.2f L", e.id, motivo, e.segundos, e.volumen));
        }
        e.limpiarRiego();
    }

    // ------------------------------------------------------------------ clima (WM_W via API_Central)

    /** WM_W notifica (activa=true) o cancela (activa=false) una alerta climatica. false si la WS no existe. */
    static boolean alertaClima(String id, boolean activa, String motivo, String ciudad, Double temp, String origen) {
        synchronized (LOCK) {
            EstacionWS e = estaciones.get(id);
            if (e == null) return false;
            ultimoContactoClima = System.currentTimeMillis();
            if (ciudad != null && !ciudad.isBlank()) e.ciudad = limpiar(ciudad);
            if (temp != null) e.temperatura = temp;
            if (activa) {
                motivo = limpiar(motivo == null || motivo.isBlank() ? "condiciones climaticas adversas" : motivo);
                if (!e.alertaClima) {
                    e.alertaClima = true;
                    e.motivoClima = motivo;
                    e.alertaDesde = ahora();
                    auditar(Auditoria.AVISO, "ALERTA_CLIMA", "WM_W", origen, id + ": " + motivo + (e.tieneRiego()
                            ? " | el riego en curso terminara con normalidad y despues la WS quedara FUERA DE SERVICIO"
                            : " | WS FUERA DE SERVICIO"));
                    enviarOrden(id, "ALERTA_CLIMA#" + id + "#" + motivo);   // mensaje de parada a la WS
                    if (e.tieneRiego() && e.objetivo == 0) {
                        // Riego sin limite: no terminaria nunca por si solo. Se para como fin normal (FIN con motivo)
                        enviarOrden(id, "PARAR#" + id + "#ALERTA_CLIMA");
                        notificar(e.operario, e.idRiego, "INFO", id + ": riego sin limite detenido por alerta climatica");
                    }
                    actualizar(e);
                } else if (!motivo.equals(e.motivoClima)) {
                    e.motivoClima = motivo;
                    panelSucio = true;
                }
            } else if (e.alertaClima) {
                e.alertaClima = false;
                e.motivoClima = "";
                e.alertaDesde = "";
                auditar(Auditoria.INFO, "FIN_ALERTA_CLIMA", "WM_W", origen, id + ": el clima vuelve a ser favorable, la WS se restaura");
                enviarOrden(id, "FIN_ALERTA#" + id);
                actualizar(e);
            }
            return true;
        }
    }

    /** Informe periodico de clima de WM_W para el panel. false si la WS no existe. */
    /**
     * Informe de clima de WM_W para una WS. Si WM_W no ha podido consultar OpenWeather manda "error": se muestra en
     * el panel y se audita una vez (y otra cuando se recupera), sin tocar la alerta climatica.
     */
    static boolean informeClima(String id, String ciudad, Double temp, String descripcion, String error, String ip) {
        synchronized (LOCK) {
            EstacionWS e = estaciones.get(id);
            if (e == null) return false;
            ultimoContactoClima = System.currentTimeMillis();
            e.ciudad = limpiar(ciudad == null ? "" : ciudad);
            e.climaRecibido = System.currentTimeMillis();
            String err = limpiar(error == null ? "" : error);
            if (!err.isEmpty()) {
                e.temperatura = null;
                e.descClima = "Imposible acceder al clima: " + err;
                if (!err.equals(e.errorClima))
                    auditar(Auditoria.ERROR, "CLIMA_KO", "WM_W", ip, id + " (" + e.ciudad + "): Imposible acceder al clima. "
                            + "Conexion con OpenWeather no disponible: " + err);
            } else {
                if (!e.errorClima.isEmpty())
                    auditar(Auditoria.INFO, "CLIMA_OK", "WM_W", ip, id + " (" + e.ciudad + "): conexion con OpenWeather restablecida");
                e.temperatura = temp;
                e.descClima = limpiar(descripcion == null ? "" : descripcion);
            }
            e.errorClima = err;
            return true;
        }
    }

    // ------------------------------------------------------------------ Kafka

    private static void crearTopics(String broker) {
        Properties p = new Properties();
        p.put("bootstrap.servers", broker);
        p.put("request.timeout.ms", "8000");
        p.put("default.api.timeout.ms", "10000");
        try (AdminClient admin = AdminClient.create(p)) {
            for (String t : List.of(T_PETICIONES, T_ORDENES, T_EVENTOS, T_NOTIF, T_RED)) {
                try {
                    admin.createTopics(List.of(new NewTopic(t, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
                } catch (ExecutionException ex) {
                    if (!(ex.getCause() instanceof TopicExistsException)) throw ex;
                }
            }
            kafkaOk = true;
            log("[KAFKA] Conectado a " + broker + ". Topics listos.");
        } catch (Exception e) {
            log("[KAFKA] AVISO: no se pudo contactar con el broker " + broker + " (" + e.getMessage()
                    + "). Se seguira reintentando.");
        }
    }

    private static void bucleConsumidor(String broker) {
        Properties p = KafkaUtil.propsConsumidor(broker, "wm-central", "earliest", "wm-central-1");
        String ultimoError = null;   // el mismo error solo se muestra una vez (si no, sale cada 3 s)
        while (true) {
            try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
                ultimoError = null;
                c.subscribe(List.of(T_PETICIONES, T_EVENTOS));
                while (true) {
                    ConsumerRecords<String, String> recs = c.poll(java.time.Duration.ofMillis(500));
                    for (ConsumerRecord<String, String> r : recs) {
                        try {
                            if (T_PETICIONES.equals(r.topic())) procesarPeticion(r.value(), r.timestamp());
                            else procesarEvento(r.value(), r.timestamp());
                        } catch (Exception ex) {
                            log("[KAFKA] Mensaje ignorado (" + ex.getMessage() + "): " + recortar(r.value()));
                        }
                    }
                }
            } catch (Exception e) {
                if (!String.valueOf(e.getMessage()).equals(ultimoError)) {
                    ultimoError = String.valueOf(e.getMessage());
                    log("[KAFKA] Error en el consumidor: " + ultimoError + ". Reintentando cada 3 s");
                }
                dormir(3000);
            }
        }
    }

    /**
     * Abre un sobre cifrado CIF#idWS#... con la clave de esa WS. Devuelve [idWS, texto en claro] o null si no se
     * puede (WS sin clave vigente, clave incorrecta o mensaje manipulado): se descarta y se audita.
     */
    static String[] abrirSobre(String msg, long ts) {
        String[] partes = Seguridad.partesSobre(msg);
        boolean reciente = System.currentTimeMillis() - ts < 30_000;   // los viejos (releidos al arrancar) no se auditan
        if (partes == null) {
            if (reciente) auditar(Auditoria.ERROR, "MENSAJE_NO_VALIDO", "desconocido", "Kafka", "Sobre cifrado mal formado: descartado");
            return null;
        }
        String ws = partes[0];
        String clave;
        synchronized (LOCK) {
            EstacionWS e = estaciones.get(ws);
            clave = e == null ? null : e.clave;
        }
        if (clave == null) {
            if (reciente) avisoCifrado(ws, "Mensaje cifrado de " + ws + " descartado: no tiene clave vigente (revocada, dada de baja o sin autenticar)");
            return null;
        }
        try {
            return new String[]{ws, Seguridad.abrirSobre(clave, partes)};
        } catch (GeneralSecurityException ex) {
            if (reciente) avisoCifrado(ws, "Mensaje de " + ws + " que no se puede descifrar/verificar con su clave "
                    + "(clave antigua o mensaje manipulado): descartado");
            return null;
        }
    }

    /** Audita un problema de cifrado de una WS como mucho una vez cada 10 s (llegan mensajes cada segundo). */
    private static void avisoCifrado(String ws, String texto) {
        synchronized (LOCK) {
            EstacionWS e = estaciones.get(ws);
            long ahora = System.currentTimeMillis();
            if (e != null && ahora - e.ultimoAvisoCifrado < 10_000) return;
            if (e != null) e.ultimoAvisoCifrado = ahora;
            auditar(Auditoria.ERROR, "CIFRADO_KO", ws, e == null ? "" : e.ipMonitor, texto);
        }
    }

    /**
     * Peticiones (topic peticiones-riego):
     *   FO (en claro):   PETICION#idPeticion#operario#ws#segundos#ipFO  |  PARAR#idPeticion#operario#ws#ipFO
     *                    LATIDO#idOperario#token#ipFO (cada 2 s)
     *   WS (cifrada):    CIF#ws#{PETICION#idPeticion#MANUAL-ws#ws#segundos}
     */
    static void procesarPeticion(String msg, long ts) {
        String wsCifrado = null;
        if (Seguridad.esSobre(msg)) {
            String[] sobre = abrirSobre(msg, ts);
            if (sobre == null) return;
            wsCifrado = sobre[0];
            msg = sobre[1];
        }
        String[] c = msg.split("#", -1);
        String tipo = c[0];
        if ("LATIDO".equals(tipo)) {           // LATIDO#idOperario#token#ip (cada 2 s desde cada FO)
            String id = c[1].trim();
            if (idValido(id) && System.currentTimeMillis() - ts < 10_000)
                latidoOperario(id, c.length > 2 ? c[2].trim() : "", c.length > 3 ? c[3].trim() : "");
            return;
        }
        if (c.length < 4) throw new IllegalArgumentException("formato no valido");
        String idPet = c[1];
        String op = c[2];
        String ws = c[3];
        boolean manual = op.startsWith("MANUAL-");
        String ip = "PARAR".equals(tipo) ? (c.length > 4 ? c[4] : "") : (c.length > 5 ? c[5] : "");
        boolean reciente = System.currentTimeMillis() - ts < PETICION_CADUCADA_MS;

        // Seguridad: las peticiones de una WS deben venir cifradas con SU clave; nadie puede hacerse pasar por la Central
        if (manual && wsCifrado == null) {
            if (reciente) auditar(Auditoria.ERROR, "MENSAJE_NO_CIFRADO", op, ip, "Peticion de riego manual para " + ws
                    + " SIN CIFRAR: descartada (posible suplantacion de la WS)");
            return;
        }
        if (wsCifrado != null && (!manual || !ws.equals(wsCifrado) || !op.equals("MANUAL-" + wsCifrado))) {
            auditar(Auditoria.ERROR, "SUPLANTACION", wsCifrado, "", "Mensaje cifrado de " + wsCifrado
                    + " con contenido de otra estacion/operario (" + op + " -> " + ws + "): descartado");
            return;
        }
        if ("CENTRAL".equals(op)) {
            if (reciente) auditar(Auditoria.ERROR, "SUPLANTACION", op, ip, "Peticion por Kafka firmada como CENTRAL: descartada");
            return;
        }

        if (!reciente) {
            log("[PETICION] " + idPet + " de " + op + " descartada: caducada (WM_Central no estaba disponible)");
            notificar(op, idPet, "DENEGADA", "Peticion caducada: WM_Central no estaba disponible cuando se envio");
            return;
        }

        if ("PARAR".equals(tipo)) {
            synchronized (LOCK) {
                EstacionWS e = estaciones.get(ws);
                if (e != null && e.tieneRiego() && e.operario.equals(op)) {
                    auditar(Auditoria.INFO, "RIEGO_PARADA", op, ip, op + " solicita parar el riego de " + ws);
                    enviarOrden(ws, "PARAR#" + ws + "#PARADA_POR_" + op);
                    notificar(op, e.idRiego, "INFO", "Orden de parada enviada a " + ws);
                } else if (e != null && e.tieneRiego()) {
                    auditar(Auditoria.AVISO, "RIEGO_PARADA_DENEGADA", op, ip, op + " intenta parar el riego de " + ws + " (es de " + e.operario + ")");
                    notificar(op, idPet, "DENEGADA", "No puede parar " + ws + ": el riego en curso es de otro operario");
                } else {
                    notificar(op, idPet, "INFO", "No tiene ningun riego activo en " + ws);
                }
            }
            return;
        }

        int seg;
        try { seg = Integer.parseInt(c[4].trim()); } catch (Exception ex) { seg = -1; }
        log("[PETICION] " + op + (ip.isEmpty() ? "" : " (" + ip + ")") + " solicita riego en " + ws + " durante " + durTxt(seg) + " (id " + idPet + ")");
        notificar(op, idPet, "INFO", "Peticion recibida en WM_Central. Validando disponibilidad de " + ws + "...");
        autorizarRiego(idPet, op, ws, seg, ip);
    }

    /** Validacion comun para peticiones de FO, de la propia WS o de la Central. Devuelve null si se autoriza o el motivo del rechazo. */
    static String autorizarRiego(String idPet, String op, String ws, int seg, String origen) {
        String motivo = null;
        boolean esFO = !op.startsWith("MANUAL-") && !"CENTRAL".equals(op);
        if (esFO && !bd.existeOperario(op)) motivo = "Operario " + op + " no registrado en WM_Central";
        else if (seg < 0 || seg > 3600) motivo = "Duracion no valida (1-3600 s, o 0 = sin limite)";

        synchronized (LOCK) {
            EstacionWS e = estaciones.get(ws);
            if (motivo == null && e == null) motivo = "La WS " + ws + " no existe";
            else if (motivo == null && !EstacionWS.AVAILABLE.equals(e.estado))
                motivo = ws + " no disponible (" + e.estado + ": " + e.detalle() + ")";

            if (motivo != null) {
                auditar(Auditoria.AVISO, "RIEGO_DENEGADO", op, origen, idPet + " (" + op + " -> " + ws + "): " + motivo);
                notificar(op, idPet, "DENEGADA", "Riego DENEGADO: " + motivo);
                return motivo;
            }
            e.limpiarRiego();
            e.idRiego = idPet;
            e.operario = op;
            e.objetivo = seg;
            e.pendienteDesde = System.currentTimeMillis();
            actualizar(e);
            enviarOrden(ws, "INICIAR#" + ws + "#" + seg + "#" + op + "#" + idPet);
            auditar(Auditoria.INFO, "RIEGO_AUTORIZADO", op, origen, idPet + ": " + ws + " regara " + durTxt(seg) + " para " + op);
            notificar(op, idPet, "AUTORIZADA", "Riego AUTORIZADO en " + ws + " (" + durTxt(seg) + "). Orden enviada a la WS.");
            return null;
        }
    }

    /**
     * Eventos de las WS (topic eventos-ws), SIEMPRE cifrados: CIF#ws#{evento}
     *  INICIO#ws#op#idRiego#objetivo#caudal
     *  TEL#ws#op#idRiego#segundos#objetivo#caudal#volumen
     *  FIN#ws#op#idRiego#segundos#litros#motivo
     *  RECHAZO#ws#op#idRiego#motivo
     */
    static void procesarEvento(String msgCifrado, long ts) {
        boolean reciente = System.currentTimeMillis() - ts < 10_000;
        if (!Seguridad.esSobre(msgCifrado)) {
            if (reciente) auditar(Auditoria.ERROR, "MENSAJE_NO_CIFRADO", "desconocido", "Kafka",
                    "Evento de WS SIN CIFRAR descartado: " + recortar(msgCifrado));
            return;
        }
        String[] sobre = abrirSobre(msgCifrado, ts);
        if (sobre == null) return;
        String msg = sobre[1];
        String[] c = msg.split("#", -1);
        String tipo = c[0], ws = c[1], op = c[2], id = c[3];
        if (!ws.equals(sobre[0])) {
            auditar(Auditoria.ERROR, "SUPLANTACION", sobre[0], "", "Evento cifrado por " + sobre[0] + " pero dice ser de " + ws + ": descartado");
            return;
        }

        synchronized (LOCK) {
            EstacionWS e = estaciones.get(ws);
            if (e == null) return;
            switch (tipo) {
                case "INICIO": {
                    // INICIO viejo (p.ej. releido tras reiniciar la Central) o de un riego ya cerrado: ignorar,
                    // si no la WS se quedaba "regando" un riego que ya no existe
                    if (!reciente || finalizados.contains(id)) return;
                    // Primero se convierten los numeros y despues se toca el estado: si el mensaje viene mal
                    // formado salta la excepcion sin dejar la WS a medias (antes quedaba "regando" sin riego)
                    int objetivo = Integer.parseInt(c[4]);
                    double caudal = Double.parseDouble(c[5]);
                    e.idRiego = id;
                    e.operario = op;
                    e.objetivo = objetivo;
                    e.caudal = caudal;
                    e.segundos = 0;
                    e.volumen = 0;
                    e.pendienteDesde = 0;
                    e.ultimaActividad = System.currentTimeMillis();
                    log("[RIEGO] " + ws + ": electrovalvula ABIERTA (" + durTxt(e.objetivo) + ", op " + op + ")");
                    notificar(op, id, "INICIO", ws + ": electrovalvula abierta, regando " + durTxt(e.objetivo));
                    actualizar(e);
                    break;
                }
                case "TEL":
                    if (!reciente || finalizados.contains(id)) return; // vieja o de un riego ya terminado
                    if (!e.tieneRiego() || e.idRiego.equals(id)) {
                        // Igual que en INICIO: convertir antes de modificar el estado
                        int segundos = Integer.parseInt(c[4]);
                        int objetivo = Integer.parseInt(c[5]);
                        double caudal = Double.parseDouble(c[6]);
                        double volumen = Double.parseDouble(c[7]);
                        e.ultimaActividad = System.currentTimeMillis();
                        e.idRiego = id;
                        e.operario = op;
                        e.segundos = segundos;
                        e.objetivo = objetivo;
                        e.caudal = caudal;
                        e.volumen = volumen;
                        e.pendienteDesde = 0;
                        notificar(op, id, "TEL", String.format(Locale.ROOT, "%s regando | %.1f L/min | %.2f L | %d/%s s",
                                ws, e.caudal, e.volumen, e.segundos, e.objetivo == 0 ? "sin limite" : String.valueOf(e.objetivo)));
                        panelSucio = true;
                    }
                    break;
                case "FIN": {
                    int seg = Integer.parseInt(c[4]);
                    double litros = Double.parseDouble(c[5]);
                    String motivo = c[6];
                    boolean nuevo = bd.guardarRiego(id, ws, op, seg, litros, motivo);
                    finalizados.add(id);
                    if (finalizados.size() > 500) finalizados.remove(finalizados.iterator().next());
                    if (e.idRiego.equals(id)) e.limpiarRiego();
                    if (nuevo) {
                        e.litrosTotales += litros;
                        auditar(Auditoria.INFO, "RIEGO_FIN", op, e.ipMonitor, String.format(Locale.ROOT,
                                "%s FINALIZADO (%s) | %d s | %.2f L | op %s -> guardado en SQLite", ws, motivo, seg, litros, op));
                        notificar(op, id, "FIN", String.format(Locale.ROOT,
                                "RESUMEN riego en %s | Motivo: %s | Duracion: %d s | Volumen total: %.2f L",
                                ws, motivo, seg, litros));
                    }
                    actualizar(e);
                    break;
                }
                case "RECHAZO": {
                    // El motivo se lee ANTES de tocar el estado: si faltaba, la excepcion dejaba la WS a medias
                    String motivoRechazo = c.length > 4 ? c[4] : "sin motivo";
                    if (e.idRiego.equals(id)) e.limpiarRiego();
                    auditar(Auditoria.AVISO, "RIEGO_RECHAZADO", ws, e.ipMonitor, ws + " rechaza la orden " + id + ": " + motivoRechazo);
                    notificar(op, id, "DENEGADA", ws + " ha rechazado el riego: " + motivoRechazo);
                    actualizar(e);
                    break;
                }
                default:
                    break;
            }
        }
    }

    /** Riegos ya finalizados (para ignorar telemetria que llegue tarde). Protegido por LOCK. */
    static final Set<String> finalizados = new LinkedHashSet<>();

    /** Orden a una WS, cifrada con la clave de esa WS (sin clave vigente no se puede enviar). */
    static void enviarOrden(String ws, String orden) {
        String clave;
        synchronized (LOCK) {
            EstacionWS e = estaciones.get(ws);
            clave = e == null ? null : e.clave;
        }
        if (clave == null) {
            log("[CIFRADO] No se envia la orden " + orden.split("#")[0] + " a " + ws + ": no tiene clave de cifrado vigente");
            return;
        }
        try {
            enviar(T_ORDENES, ws, Seguridad.sobre(ws, clave, orden));
        } catch (GeneralSecurityException ex) {
            log("[CIFRADO] Error cifrando la orden para " + ws + ": " + ex.getMessage());
        }
    }

    /** NOTIF#operario#idPeticion#TIPO#texto  (solo a operarios reales; los FO no cifran) */
    static void notificar(String operario, String idPet, String tipo, String texto) {
        if (operario == null || operario.isEmpty() || "CENTRAL".equals(operario) || operario.startsWith("MANUAL-")) return;
        enviar(T_NOTIF, operario, "NOTIF#" + operario + "#" + idPet + "#" + tipo + "#" + texto.replace('#', ' '));
    }

    /** Envios en un hilo aparte: si Kafka cae, send() puede bloquear y no queremos frenar a la Central. */
    static final ThreadPoolExecutor envios = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(500), new ThreadPoolExecutor.DiscardOldestPolicy());

    static void enviar(String topic, String key, String valor) {
        envios.execute(() -> {
            KafkaProducer<String, String> p = productor;
            if (p == null) { estadoKafka(new IllegalStateException("broker no accesible todavia")); return; }
            try {
                p.send(new ProducerRecord<>(topic, key, valor), (md, ex) -> estadoKafka(ex));
            } catch (Exception ex) {
                estadoKafka(ex);
            }
        });
    }

    private static void estadoKafka(Exception ex) {
        if (ex != null && kafkaOk) {
            kafkaOk = false;
            auditar(Auditoria.ERROR, "KAFKA_KO", "WM_Central", broker, "Broker Kafka inaccesible (" + ex.getMessage() + ")");
            panelSucio = true;
        } else if (ex == null && !kafkaOk) {
            kafkaOk = true;
            log("[KAFKA] Conexion con el broker OK");
            panelSucio = true;
        }
    }

    // ------------------------------------------------------------------ ordenes de Central (API_Central / consola)

    /** accion = REGAR | PARAR | BLOQUEAR | ACTIVAR | REVOCAR ; ws = id o ALL. Devuelve null si la WS no existe. */
    static String ordenCentral(String accion, String ws, int segundos, String actor, String origen) {
        List<String> destino = new ArrayList<>();
        synchronized (LOCK) {
            if ("ALL".equalsIgnoreCase(ws)) destino.addAll(estaciones.keySet());
            else if (estaciones.containsKey(ws)) destino.add(ws);
            else return null;
        }
        if (destino.isEmpty()) return "No hay ninguna WS registrada";
        StringBuilder res = new StringBuilder();
        for (String id : destino) {
            synchronized (LOCK) {
                EstacionWS e = estaciones.get(id);
                if (e == null) continue;   // dada de baja mientras tanto
                switch (accion.toUpperCase()) {
                    case "BLOQUEAR":
                        e.bloqueada = true;
                        bd.setBloqueada(id, true);
                        auditar(Auditoria.AVISO, "BLOQUEO", actor, origen, "Orden BLOQUEAR -> " + id + " (Out of Service)");
                        if (e.tieneRiego()) {
                            enviarOrden(id, "PARAR#" + id + "#BLOQUEO_CENTRAL");
                            notificar(e.operario, e.idRiego, "INFO", id + " bloqueada por WM_Central: el riego se detiene");
                        }
                        actualizar(e);
                        res.append(id).append(": bloqueada. ");
                        break;
                    case "ACTIVAR":
                        e.bloqueada = false;
                        bd.setBloqueada(id, false);
                        auditar(Auditoria.INFO, "DESBLOQUEO", actor, origen, "Orden ACTIVAR -> " + id);
                        actualizar(e);
                        res.append(id).append(": activada. ");
                        break;
                    case "PARAR":
                        if (e.tieneRiego()) {
                            auditar(Auditoria.INFO, "RIEGO_PARADA", actor, origen, "Orden PARAR -> " + id);
                            enviarOrden(id, "PARAR#" + id + "#PARADA_POR_CENTRAL");
                            notificar(e.operario, e.idRiego, "INFO", "WM_Central ha parado el riego de " + id);
                            res.append(id).append(": orden de parada enviada. ");
                        } else {
                            res.append(id).append(": no tiene riego en curso. ");
                        }
                        break;
                    case "REGAR":
                        String idPet = "CEN-" + id + "-" + System.currentTimeMillis();
                        log("[CENTRAL] Orden REGAR -> " + id + " durante " + durTxt(segundos) + " (" + actor + ")");
                        String motivo = autorizarRiego(idPet, "CENTRAL", id, segundos, origen);
                        res.append(id).append(motivo == null ? ": riego iniciado. " : ": DENEGADO, " + motivo + ". ");
                        break;
                    case "REVOCAR":
                        res.append(revocarClave(id, actor, origen)).append(' ');
                        break;
                    default:
                        return "Accion desconocida: " + accion;
                }
            }
        }
        return res.toString().trim();
    }

    // ------------------------------------------------------------------ operarios conectados

    static final long FO_TIMEOUT_MS = 6000;
    /** id operario -> ultimo latido recibido. Protegido por LOCK. */
    static final Map<String, Long> operarios = new TreeMap<>();
    static final Set<String> operariosConectados = new HashSet<>();
    /** id operario -> IP desde la que trabaja (para la auditoria). Protegido por LOCK. */
    static final Map<String, String> ipsFO = new HashMap<>();
    /** id operario -> token de la instancia (ventana) de WM_FO aceptada. Protegido por LOCK. */
    static final Map<String, String> tokensFO = new HashMap<>();
    /** "id#token" de duplicados ya avisados en el log (para no repetir el aviso cada 2 s). */
    static final Set<String> duplicadosAvisados = new HashSet<>();

    /**
     * Cada ventana de WM_FO envia un token aleatorio. Si llega un token distinto para un operario que
     * sigue vivo es un DUPLICADO (mismo ID abierto dos veces): se ignora. El FO duplicado ve en estado-red
     * que el token aceptado no es el suyo y se cierra antes de unirse al grupo Kafka del operario.
     * Si el FO anterior se cayo, deja de enviar latidos y a los FO_TIMEOUT_MS se acepta el nuevo token.
     */
    static void latidoOperario(String id, String token, String ip) {
        synchronized (LOCK) {
            String actual = tokensFO.get(id);
            if (operariosConectados.contains(id) && actual != null && !actual.equals(token)) {
                if (duplicadosAvisados.add(id + "#" + token)) {
                    auditar(Auditoria.AVISO, "FO_DUPLICADO", id, ip, "Otra ventana de " + id
                            + " intenta conectarse, pero la anterior sigue activa: se ignora");
                }
                return;
            }
            tokensFO.put(id, token);
            if (!ip.isEmpty()) ipsFO.put(id, ip);
            operarios.put(id, System.currentTimeMillis());
            if (operariosConectados.add(id)) {
                auditar(Auditoria.INFO, "FO_CONECTADO", id, ip, "Operario " + id + " CONECTADO"
                        + (bd.existeOperario(id) ? "" : " (NO registrado en la BD)"));
                panelSucio = true;
            }
        }
    }

    /** Detecta operarios que han dejado de enviar latidos. Llamar con LOCK. */
    private static void revisarOperarios(long ahora) {
        for (Iterator<String> it = operariosConectados.iterator(); it.hasNext(); ) {
            String id = it.next();
            if (ahora - operarios.getOrDefault(id, 0L) > FO_TIMEOUT_MS) {
                it.remove();
                auditar(Auditoria.INFO, "FO_DESCONECTADO", id, ipsFO.get(id), "Operario " + id + " DESCONECTADO (sin latidos)");
                panelSucio = true;
            }
        }
    }

    /** Riego actual de un operario ("" si no tiene). Llamar con LOCK. */
    static String riegoDe(String op) {
        for (EstacionWS e : estaciones.values()) {
            if (e.tieneRiego() && e.operario.equals(op)) return e.id;
        }
        return "";
    }

    // ------------------------------------------------------------------ sincronizacion con WM_Registry

    /** Cada 3 s: las WS de la Central son las que estan dadas de alta en WM_Registry. */
    private static void bucleRegistry() {
        boolean avisado = false;
        while (true) {
            try {
                List<Map<String, Object>> lista = ClienteRegistry.listar();
                sincronizarRegistry(lista);
                if (!registryOk) {
                    registryOk = true;
                    log("[REGISTRY] Conectado a WM_Registry (" + ClienteRegistry.url + "): " + lista.size() + " WS registradas");
                    panelSucio = true;
                }
                avisado = false;
                ultimaSyncRegistry = System.currentTimeMillis();
            } catch (Exception ex) {
                if (registryOk || !avisado) {
                    auditar(Auditoria.ERROR, "REGISTRY_KO", "WM_Central", ClienteRegistry.url, "No se puede contactar con WM_Registry ("
                            + ex.getMessage() + "): no se podran autenticar WS. Reintentando cada 3 s");
                    avisado = true;
                    panelSucio = true;
                }
                registryOk = false;
            }
            dormir(3000);
        }
    }

    static void sincronizarRegistry(List<Map<String, Object>> lista) {
        Map<String, Map<String, Object>> reg = new HashMap<>();
        for (Map<String, Object> m : lista) {
            String id = Json.str(m, "id", "");
            if (idValido(id)) reg.put(id, m);
        }
        synchronized (LOCK) {
            for (Map.Entry<String, Map<String, Object>> en : reg.entrySet()) {
                String id = en.getKey();
                String ubic = limpiar(Json.str(en.getValue(), "ubicacion", id));
                String alta = Json.str(en.getValue(), "fechaAlta", "");
                EstacionWS e = estaciones.get(id);
                if (e == null) {
                    e = new EstacionWS(id, ubic);
                    e.fechaAlta = alta;
                    e.litrosTotales = bd.litrosTotales(id);
                    estaciones.put(id, e);
                    bd.registrarEstacion(id, ubic);
                    auditar(Auditoria.INFO, "WS_ALTA", id, Json.str(en.getValue(), "ipAlta", ""),
                            "WS " + id + " (" + ubic + ") dada de alta en WM_Registry");
                    actualizar(e);
                } else {
                    if (!e.ubicacion.equals(ubic)) {
                        log("[REGISTRY] " + id + " actualiza su ubicacion: " + ubic);
                        e.ubicacion = ubic;
                        bd.registrarEstacion(id, ubic);
                        panelSucio = true;
                    }
                    if (!alta.equals(e.fechaAlta)) {
                        e.fechaAlta = alta;
                        panelSucio = true;
                    }
                }
            }
            for (Iterator<EstacionWS> it = estaciones.values().iterator(); it.hasNext(); ) {
                EstacionWS e = it.next();
                if (reg.containsKey(e.id)) continue;
                // Baja en el Registry (o WS antigua que nunca se registro en el): fuera de la Central
                if (e.tieneRiego()) {
                    enviarOrden(e.id, "PARAR#" + e.id + "#BAJA_REGISTRY");
                    cerrarRiego(e, "BAJA_REGISTRY");
                }
                if (e.monitor != null) {
                    HiloServidor h = e.monitor;
                    e.monitor = null;
                    h.cerrar();
                }
                bd.borrarEstacion(e.id);
                it.remove();
                auditar(Auditoria.AVISO, "WS_BAJA", e.id, e.ipMonitor, "WS " + e.id
                        + " no esta dada de alta en WM_Registry: se elimina de WM_Central junto con sus claves");
                panelSucio = true;
            }
        }
    }

    // ------------------------------------------------------------------ latido + panel

    private static void bucleLatido() {
        while (true) {
            dormir(1000);
            StringBuilder sb = new StringBuilder("RED#").append(System.currentTimeMillis()).append("#");
            synchronized (LOCK) {
                long ahora = System.currentTimeMillis();
                revisarOperarios(ahora);
                for (EstacionWS e : estaciones.values()) {
                    // Orden autorizada pero la WS nunca confirmo el inicio
                    if (e.pendienteDesde > 0 && ahora - e.pendienteDesde > PENDIENTE_TIMEOUT_MS
                            && !EstacionWS.SALUD_OK_REGANDO.equals(e.salud)) {
                        auditar(Auditoria.AVISO, "RIEGO_SIN_RESPUESTA", e.id, e.ipMonitor, e.id
                                + " no confirmo el inicio del riego " + e.idRiego + ". Se cancela.");
                        notificar(e.operario, e.idRiego, "ERROR", e.id + " no ha respondido a la orden de riego");
                        e.limpiarRiego();
                        actualizar(e);
                    }
                    // Riego que la Central cree activo pero del que la WS ya no informa (p.ej. FIN perdido)
                    if (e.tieneRiego() && e.pendienteDesde == 0 && EstacionWS.SALUD_OK_IDLE.equals(e.salud)
                            && ahora - e.ultimaActividad > 5000) {
                        log("[RIEGO] " + e.id + ": la WS ya no esta regando. Se libera.");
                        e.limpiarRiego();
                        actualizar(e);
                    }
                    sb.append(e.id).append(',').append(e.ubicacion).append(',').append(e.estado).append(';');
                }
                // RED#ts#ws,ubicacion,estado;...#operario=token;...  (el token lo usa WM_FO para detectar duplicados)
                sb.append('#');
                for (String op : operariosConectados) sb.append(op).append('=').append(tokensFO.getOrDefault(op, "")).append(';');
            }
            enviar(T_RED, "central", sb.toString());
            if (panelSucio) {
                panelSucio = false;
                imprimirPanel();
            }
        }
    }

    /** Recalcula el estado de la WS y lo guarda en BD si ha cambiado. Llamar con LOCK. */
    static void actualizar(EstacionWS e) {
        recalcular(e);
        panelSucio = true;
    }

    /** Como actualizar(), pero solo marca el panel para redibujar si el estado ha cambiado. Llamar con LOCK. */
    static void recalcular(EstacionWS e) {
        String nuevo = e.calcularEstado();
        if (!nuevo.equals(e.estado)) {
            // Cambio de situacion de la WS -> auditoria (sin repetirlo en la consola: ya se ve en el panel)
            Auditoria.registrar(Auditoria.INFO, "ESTADO_WS", e.id, e.ipMonitor, e.id + ": " + e.estado + " -> " + nuevo
                    + " (" + detalleDe(e, nuevo) + ")");
            e.estado = nuevo;
            bd.actualizarEstado(e.id, nuevo);
            panelSucio = true;
        }
    }

    private static String detalleDe(EstacionWS e, String estado) {
        String antes = e.estado;
        e.estado = estado;
        String d = e.detalle();
        e.estado = antes;
        return d;
    }

    static void imprimirPanel() {
        StringBuilder sb = new StringBuilder();
        String linea = "+--------+----------------------+----------------+----------+-----------+--------------------------------------------------+";
        sb.append('\n').append(linea).append('\n');
        sb.append(String.format("| %-6s | %-20s | %-14s | %8s | %-9s | %-48s |%n", "ID", "UBICACION", "ESTADO", "TOTAL L", "TOKEN", "DETALLE"));
        sb.append(linea).append('\n');
        synchronized (LOCK) {
            for (EstacionWS e : estaciones.values()) {
                String token = e.clave != null ? Seguridad.huella(e.clave) : e.claveRevocada ? "REVOCADO" : "-";
                sb.append(String.format(Locale.ROOT, "| %-6s | %-20.20s | %-14s | %8.1f | %-9s | %-48.48s |%n",
                        e.id, e.ubicacion, e.estado, e.litrosTotales + e.volumen, token, e.detalle()));
            }
            sb.append(linea).append('\n').append("  Operarios conectados (").append(operariosConectados.size()).append("): ");
            if (operariosConectados.isEmpty()) sb.append("ninguno");
            for (String op : new TreeSet<>(operariosConectados)) {
                String r = riegoDe(op);
                sb.append(op).append(r.isEmpty() ? "" : " [regando " + r + "]").append("  ");
            }
            sb.append('\n');
        }
        sb.append(linea).append("  Kafka: ").append(kafkaOk ? "OK" : "SIN CONEXION")
                .append(" | WM_Registry: ").append(registryOk ? "OK" : "SIN CONEXION");
        System.out.println(sb);
    }

    // ------------------------------------------------------------------ consola de la Central

    /** Opciones de la Central por teclado (en Railway no hay teclado: se usa el Front / API_Central). */
    private static void consola() {
        Scanner sc = new Scanner(System.in);
        while (sc.hasNextLine()) {
            String[] in = sc.nextLine().trim().split("\\s+");
            String cmd = in[0].toUpperCase();
            String ws = in.length > 1 ? in[1].toUpperCase() : "";
            switch (cmd) {
                case "": break;
                case "REVOCAR": case "R": case "BLOQUEAR": case "B": case "ACTIVAR": case "A": {
                    if (ws.isEmpty()) { System.out.println("Indica la WS (o ALL). Ej: REVOCAR WS-01"); break; }
                    String accion = cmd.startsWith("R") ? "REVOCAR" : cmd.startsWith("B") ? "BLOQUEAR" : "ACTIVAR";
                    String r = ordenCentral(accion, ws, 0, "CONSOLA", "local");
                    System.out.println(r == null ? "La WS " + ws + " no existe" : r);
                    break;
                }
                case "AUDITORIA": case "AU":
                    for (String[] f : bd.auditoria(20, null, null, null))
                        System.out.printf("%s %-5s %-20s %-10s %-22s %s%n", f[1], f[2], f[3], f[4], f[5], f[6]);
                    break;
                default:
                    System.out.println("Opciones: REVOCAR <ws|ALL> (restaurar claves) | BLOQUEAR <ws> | ACTIVAR <ws> | AUDITORIA");
            }
        }
    }

    // ------------------------------------------------------------------ utilidades

    static void log(String texto) {
        String l = LocalTime.now().format(HORA) + " " + texto;
        System.out.println(l);
        synchronized (registro) {
            registro.addFirst(l);
            while (registro.size() > 150) registro.removeLast();
        }
    }

    /** Evento de auditoria: se muestra en la consola y se guarda (SQLite + auditoria.log). */
    static void auditar(String nivel, String evento, String actor, String origen, String texto) {
        log("[" + evento + "] " + texto + (origen == null || origen.isBlank() ? "" : " {" + origen + "}"));
        Auditoria.registrar(nivel, evento, actor, origen, texto);
    }

    static String ahora() {
        return LocalDateTime.now().format(FECHA);
    }

    /** Duracion para mostrar: 0 segundos = riego sin limite (hasta que alguien lo pare). */
    static String durTxt(int seg) {
        return seg == 0 ? "tiempo ilimitado" : seg + " s";
    }

    static String limpiar(String s) {
        return s.replaceAll("[#;,|]", " ").trim();
    }

    static String recortar(String s) {
        return s == null ? "" : s.length() > 80 ? s.substring(0, 80) + "..." : s;
    }

    static void hilo(String nombre, Runnable r) {
        Thread t = new Thread(r, nombre);
        t.setDaemon(true);
        t.start();
    }

    static void dormir(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
    }
}
