import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.Executors;

/**
 * API_Central: API REST (JSON) de WM_Central. La consumen el Front (panel web) y WM_W (oficina meteorologica).
 *
 *   GET    /api/sistema                      estado general (Kafka, WM_Registry, WM_W)
 *   GET    /api/estaciones                   WS: estado, registro, activacion, token, riego, clima y alerta
 *   GET    /api/estaciones/{id}
 *   POST   /api/estaciones/{id}/riego        {"segundos":N} iniciar riego (id = ALL: todas)        [admin]
 *   DELETE /api/estaciones/{id}/riego        parar el riego                                         [admin]
 *   PUT    /api/estaciones/{id}/bloqueo      bloquear (Out of Service)                              [admin]
 *   DELETE /api/estaciones/{id}/bloqueo      activar                                                [admin]
 *   DELETE /api/estaciones/{id}/clave        restaurar claves: revoca la clave simetrica de la WS   [admin]
 *   GET    /api/operarios                    operarios (registrados y conectados)
 *   PUT    /api/operarios/{id}               {"nombre":"..."} alta de operario                      [admin]
 *   GET    /api/riegos                       riegos en curso + historial (SQLite)
 *   GET    /api/auditoria?limite=&nivel=&actor=&evento=    registro de auditoria
 *   GET    /api/log                          ultimas lineas de la consola de WM_Central
 *   GET    /api/clima                        ultimo informe de clima de cada WS
 *   PUT    /api/clima/{id}                   informe de clima de WM_W                               [clima]
 *   GET    /api/alertas                      alertas climaticas activas
 *   PUT    /api/alertas/{id}                 WM_W notifica una alerta (helada / lluvia)            [clima]
 *   DELETE /api/alertas/{id}                 WM_W cancela la alerta                                 [clima]
 *
 * [admin] / [clima]: requieren la cabecera X-WM-Token (variables de entorno WM_TOKEN_ADMIN / WM_TOKEN_CLIMA;
 * el token de admin tambien vale para las operaciones de clima). Los accesos denegados se auditan.
 * CORS abierto: el Front se sirve desde otro dominio.
 */
public class ApiCentral {
    private static String tokenAdmin, tokenClima;

    private static final class Resp {
        final int codigo;
        final Object cuerpo;
        Resp(int codigo, Object cuerpo) { this.codigo = codigo; this.cuerpo = cuerpo; }
    }

    public static void arrancar(int puerto) throws IOException {
        tokenAdmin = Seguridad.env("WM_TOKEN_ADMIN", "admin-sd2627");
        tokenClima = Seguridad.env("WM_TOKEN_CLIMA", "clima-sd2627");
        if (tokenAdmin.equals("admin-sd2627") || tokenClima.equals("clima-sd2627"))
            WM_Central.log("[API] AVISO: WM_TOKEN_ADMIN / WM_TOKEN_CLIMA tienen el valor por defecto. Definelos como variables de entorno.");
        HttpServer srv = HttpServer.create(new InetSocketAddress(puerto), 0);
        srv.setExecutor(Executors.newFixedThreadPool(8));
        srv.createContext("/", ApiCentral::atender);
        srv.start();
        WM_Central.log("[API] API_Central (REST) escuchando en el puerto " + puerto);
    }

    private static void atender(HttpExchange ex) throws IOException {
        Resp r;
        try {
            ex.getResponseHeaders().add("Access-Control-Allow-Origin", "*");
            ex.getResponseHeaders().add("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
            ex.getResponseHeaders().add("Access-Control-Allow-Headers", "Content-Type, X-WM-Token");
            if ("OPTIONS".equalsIgnoreCase(ex.getRequestMethod())) {   // preflight CORS
                ex.sendResponseHeaders(204, -1);
                ex.close();
                return;
            }
            r = enrutar(ex.getRequestMethod().toUpperCase(), segmentos(ex.getRequestURI().getPath()), ex);
        } catch (IllegalArgumentException e) {
            r = error(400, e.getMessage());
        } catch (Exception e) {
            r = error(500, "Error interno: " + e);
        }
        byte[] b = Json.texto(r.cuerpo).getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().add("Content-Type", "application/json; charset=UTF-8");
        ex.getResponseHeaders().add("Cache-Control", "no-store");
        ex.sendResponseHeaders(r.codigo, b.length);
        try (OutputStream os = ex.getResponseBody()) { os.write(b); }
    }

    private static Resp enrutar(String metodo, String[] p, HttpExchange ex) throws IOException {
        if (p.length == 0) return ok(indice());
        if (!"api".equals(p[0])) return error(404, "Recurso no encontrado");
        String recurso = p.length > 1 ? p[1] : "";
        String id = p.length > 2 ? p[2].toUpperCase() : null;
        String sub = p.length > 3 ? p[3] : null;
        switch (recurso) {
            case "":
                return ok(indice());
            case "sistema":
                return soloGet(metodo, ApiCentral::sistema);
            case "estaciones":
                if (id == null) return soloGet(metodo, ApiCentral::estaciones);
                if (sub == null) {
                    if (!"GET".equals(metodo)) return error(405, "Metodo no permitido");
                    synchronized (WM_Central.LOCK) {
                        EstacionWS e = WM_Central.estaciones.get(id);
                        return e == null ? error(404, "La WS " + id + " no existe") : ok(jsonEstacion(e));
                    }
                }
                return accionEstacion(metodo, id, sub, ex);
            case "operarios":
                if (id == null) return soloGet(metodo, ApiCentral::operarios);
                if (!"PUT".equals(metodo)) return error(405, "Metodo no permitido");
                if (!autorizado(ex, false)) return error(401, "Token de administrador no valido (cabecera X-WM-Token)");
                return altaOperario(p[2], cuerpo(ex), ex);
            case "riegos":
                return soloGet(metodo, ApiCentral::riegos);
            case "auditoria":
                return soloGet(metodo, () -> auditoria(query(ex)));
            case "log":
                return soloGet(metodo, () -> {
                    synchronized (WM_Central.registro) { return new ArrayList<>(WM_Central.registro); }
                });
            case "clima":
                if (id == null) return soloGet(metodo, ApiCentral::clima);
                if (!"PUT".equals(metodo)) return error(405, "Metodo no permitido");
                if (!autorizado(ex, true)) return error(401, "Token de WM_W no valido (cabecera X-WM-Token)");
                Map<String, Object> inf = cuerpo(ex);
                if (!WM_Central.informeClima(id, Json.str(inf, "ciudad", ""), Json.num(inf, "temperatura"), Json.str(inf, "descripcion", ""),
                        Json.str(inf, "error", ""), ip(ex)))
                    return error(404, "La WS " + id + " no existe");
                return ok(Json.mapa("ok", true));
            case "alertas":
                if (id == null) return soloGet(metodo, ApiCentral::alertas);
                if (!"PUT".equals(metodo) && !"DELETE".equals(metodo)) return error(405, "Metodo no permitido");
                if (!autorizado(ex, true)) return error(401, "Token de WM_W no valido (cabecera X-WM-Token)");
                boolean activa = "PUT".equals(metodo);
                Map<String, Object> al = activa ? cuerpo(ex) : Collections.emptyMap();
                if (!WM_Central.alertaClima(id, activa, Json.str(al, "motivo", ""), Json.str(al, "ciudad", null),
                        Json.num(al, "temperatura"), ip(ex)))
                    return error(404, "La WS " + id + " no existe");
                return ok(Json.mapa("ws", id, "alerta", activa));
            default:
                return error(404, "Recurso no encontrado: /api/" + recurso);
        }
    }

    // ------------------------------------------------------------------ acciones sobre una WS

    private static Resp accionEstacion(String metodo, String id, String sub, HttpExchange ex) throws IOException {
        String accion;
        int segundos = 0;
        switch (sub + " " + metodo) {
            case "riego POST": {
                accion = "REGAR";
                Map<String, Object> b = cuerpo(ex);
                Double s = Json.num(b, "segundos");
                if (s == null || s != Math.rint(s)) return error(400, "Segundos no validos (1-3600, o 0 = sin limite)");
                segundos = s.intValue();
                break;
            }
            case "riego DELETE": accion = "PARAR"; break;
            case "bloqueo PUT": accion = "BLOQUEAR"; break;
            case "bloqueo DELETE": accion = "ACTIVAR"; break;
            case "clave DELETE": accion = "REVOCAR"; break;
            default: return error(405, "Operacion no permitida: " + metodo + " /api/estaciones/" + id + "/" + sub);
        }
        if (!autorizado(ex, false)) return error(401, "Token de administrador no valido (cabecera X-WM-Token)");
        String res = WM_Central.ordenCentral(accion, id, segundos, "FRONT", ip(ex));
        if (res == null) return error(404, "La WS " + id + " no existe");
        return ok(Json.mapa("ws", id, "accion", accion, "resultado", res));
    }

    private static Resp altaOperario(String id, Map<String, Object> b, HttpExchange ex) {
        id = id.trim();
        if (!WM_Central.idValido(id)) return error(400, "Id no valido (solo letras, numeros, '-' y '_', max. 32)");
        String nombre = Json.str(b, "nombre", id).trim();
        if (nombre.isEmpty()) nombre = id;
        WM_Central.bd.altaOperario(id, nombre);
        WM_Central.auditar(Auditoria.INFO, "ALTA_OPERARIO", "FRONT", ip(ex), "Operario dado de alta: " + id + " (" + nombre + ")");
        return ok(Json.mapa("id", id, "nombre", nombre, "registrado", true));
    }

    // ------------------------------------------------------------------ consultas

    private static Object indice() {
        return Json.mapa("servicio", "API_Central - WaterManagement (Release 2)",
                "recursos", List.of("GET /api/sistema", "GET /api/estaciones", "GET /api/estaciones/{id}",
                        "POST|DELETE /api/estaciones/{id}/riego", "PUT|DELETE /api/estaciones/{id}/bloqueo",
                        "DELETE /api/estaciones/{id}/clave", "GET /api/operarios", "PUT /api/operarios/{id}",
                        "GET /api/riegos", "GET /api/auditoria", "GET /api/log", "GET /api/clima", "PUT /api/clima/{id}",
                        "GET /api/alertas", "PUT|DELETE /api/alertas/{id}"));
    }

    private static Object sistema() {
        long ahora = System.currentTimeMillis();
        long clima = WM_Central.ultimoContactoClima;
        return Json.mapa("central", true,
                "hora", WM_Central.ahora(),
                "arrancadaHace", (ahora - WM_Central.arranque) / 1000,
                "kafka", WM_Central.kafkaOk,
                "broker", WM_Central.broker,
                "registry", WM_Central.registryOk,
                "registryUrl", ClienteRegistry.url,
                "registrySincronizadoHace", WM_Central.ultimaSyncRegistry == 0 ? null : (ahora - WM_Central.ultimaSyncRegistry) / 1000,
                "clima", clima != 0 && ahora - clima < 15_000,
                "climaContactoHace", clima == 0 ? null : (ahora - clima) / 1000);
    }

    private static Object estaciones() {
        List<Object> l = new ArrayList<>();
        synchronized (WM_Central.LOCK) {
            for (EstacionWS e : WM_Central.estaciones.values()) l.add(jsonEstacion(e));
        }
        return l;
    }

    /** Llamar con LOCK. La clave NUNCA sale de la Central por la API: solo su huella. */
    private static Map<String, Object> jsonEstacion(EstacionWS e) {
        long ahora = System.currentTimeMillis();
        Map<String, Object> m = Json.mapa("id", e.id, "ubicacion", e.ubicacion, "estado", e.estado, "detalle", e.detalle(),
                "bloqueada", e.bloqueada, "total", e.litrosTotales + e.volumen);
        m.put("registro", Json.mapa("registrada", !e.fechaAlta.isEmpty(), "fechaAlta", e.fechaAlta));
        m.put("activacion", Json.mapa("autenticada", e.monitor != null, "ipMonitor", e.ipMonitor, "salud", e.salud));
        m.put("token", Json.mapa("vigente", e.clave != null, "huella", Seguridad.huella(e.clave),
                "emitido", e.fechaClave, "revocado", e.claveRevocada));
        m.put("riego", e.tieneRiego() ? Json.mapa("id", e.idRiego, "operario", e.operario, "segundos", e.segundos,
                "objetivo", e.objetivo, "caudal", e.caudal, "volumen", e.volumen, "pendiente", e.pendienteDesde > 0) : null);
        m.put("clima", e.climaRecibido == 0 && e.ciudad.isEmpty() ? null : Json.mapa("ciudad", e.ciudad, "temperatura", e.temperatura,
                "descripcion", e.descClima, "hace", e.climaRecibido == 0 ? null : (ahora - e.climaRecibido) / 1000));
        m.put("alerta", Json.mapa("activa", e.alertaClima, "motivo", e.motivoClima, "desde", e.alertaDesde));
        return m;
    }

    private static Object operarios() {
        Map<String, String> registrados = WM_Central.bd.operarios();
        Set<String> ids = new TreeSet<>(registrados.keySet());
        List<Object> l = new ArrayList<>();
        long ahora = System.currentTimeMillis();
        synchronized (WM_Central.LOCK) {
            ids.addAll(WM_Central.operarios.keySet());
            for (String id : ids) {
                Long ultimo = WM_Central.operarios.get(id);
                l.add(Json.mapa("id", id, "nombre", registrados.getOrDefault(id, ""), "registrado", registrados.containsKey(id),
                        "conectado", WM_Central.operariosConectados.contains(id),
                        "visto", ultimo != null, "hace", ultimo == null ? null : (ahora - ultimo) / 1000,
                        "ip", WM_Central.ipsFO.getOrDefault(id, ""), "riego", WM_Central.riegoDe(id)));
            }
        }
        return l;
    }

    private static Object riegos() {
        List<Object> enCurso = new ArrayList<>();
        synchronized (WM_Central.LOCK) {
            for (EstacionWS e : WM_Central.estaciones.values()) {
                if (e.tieneRiego()) enCurso.add(Json.mapa("ws", e.id, "id", e.idRiego, "operario", e.operario,
                        "segundos", e.segundos, "objetivo", e.objetivo, "caudal", e.caudal, "volumen", e.volumen,
                        "pendiente", e.pendienteDesde > 0));
            }
        }
        List<Object> historial = new ArrayList<>();
        for (String[] r : WM_Central.bd.ultimosRiegos(20)) {
            historial.add(Json.mapa("fecha", r[0], "ws", r[1], "operario", r[2], "segundos", Integer.parseInt(r[3]),
                    "litros", Double.parseDouble(r[4]), "motivo", r[5]));
        }
        return Json.mapa("enCurso", enCurso, "historial", historial);
    }

    private static Object auditoria(Map<String, String> q) {
        int limite;
        try { limite = Math.max(1, Math.min(500, Integer.parseInt(q.getOrDefault("limite", "100")))); }
        catch (NumberFormatException e) { throw new IllegalArgumentException("limite no valido"); }
        List<Object> l = new ArrayList<>();
        for (String[] f : WM_Central.bd.auditoria(limite, q.get("nivel"), q.get("actor"), q.get("evento"))) {
            l.add(Json.mapa("id", Long.parseLong(f[0]), "fecha", f[1], "nivel", f[2], "evento", f[3],
                    "actor", f[4], "origen", f[5], "descripcion", f[6]));
        }
        return l;
    }

    private static Object clima() {
        List<Object> l = new ArrayList<>();
        long ahora = System.currentTimeMillis();
        synchronized (WM_Central.LOCK) {
            for (EstacionWS e : WM_Central.estaciones.values()) {
                l.add(Json.mapa("ws", e.id, "ciudad", e.ciudad, "temperatura", e.temperatura, "descripcion", e.descClima,
                        "hace", e.climaRecibido == 0 ? null : (ahora - e.climaRecibido) / 1000,
                        "alerta", e.alertaClima, "motivo", e.motivoClima));
            }
        }
        return l;
    }

    private static Object alertas() {
        List<Object> l = new ArrayList<>();
        synchronized (WM_Central.LOCK) {
            for (EstacionWS e : WM_Central.estaciones.values()) {
                if (e.alertaClima) l.add(Json.mapa("ws", e.id, "motivo", e.motivoClima, "desde", e.alertaDesde,
                        "ciudad", e.ciudad, "temperatura", e.temperatura, "estado", e.estado));
            }
        }
        return l;
    }

    // ------------------------------------------------------------------ utilidades

    private interface Consulta { Object get(); }

    private static Resp soloGet(String metodo, Consulta c) {
        return "GET".equals(metodo) ? ok(c.get()) : error(405, "Metodo no permitido (solo GET)");
    }

    private static Resp ok(Object cuerpo) {
        return new Resp(200, cuerpo);
    }

    private static Resp error(int codigo, String mensaje) {
        return new Resp(codigo, Json.mapa("error", mensaje));
    }

    /** Comprueba el token. clima = true: tambien vale el token de WM_W. Los fallos se auditan (quien y desde donde). */
    private static boolean autorizado(HttpExchange ex, boolean clima) {
        String t = ex.getRequestHeaders().getFirst("X-WM-Token");
        boolean ok = Seguridad.iguales(t, tokenAdmin) || (clima && Seguridad.iguales(t, tokenClima));
        if (!ok) {
            WM_Central.auditar(Auditoria.AVISO, "API_DENEGADA", clima ? "WM_W?" : "FRONT?", ip(ex), ex.getRequestMethod() + " "
                    + ex.getRequestURI().getPath() + " rechazado: token " + (t == null || t.isEmpty() ? "ausente" : "no valido"));
        }
        return ok;
    }

    /** IP del cliente (detras del proxy de Railway viene en X-Forwarded-For). */
    static String ip(HttpExchange ex) {
        String xff = ex.getRequestHeaders().getFirst("X-Forwarded-For");
        if (xff != null && !xff.isBlank()) return xff.split(",")[0].trim();
        return ex.getRemoteAddress().getAddress().getHostAddress();
    }

    private static Map<String, Object> cuerpo(HttpExchange ex) throws IOException {
        String txt = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8).trim();
        return txt.isEmpty() ? new HashMap<>() : Json.objeto(txt);
    }

    private static String[] segmentos(String ruta) {
        List<String> l = new ArrayList<>();
        for (String s : ruta.split("/")) {
            if (!s.isEmpty()) l.add(URLDecoder.decode(s, StandardCharsets.UTF_8));
        }
        return l.toArray(new String[0]);
    }

    private static Map<String, String> query(HttpExchange ex) {
        Map<String, String> m = new HashMap<>();
        String q = ex.getRequestURI().getRawQuery();
        if (q == null) return m;
        for (String par : q.split("&")) {
            int i = par.indexOf('=');
            if (i > 0) m.put(URLDecoder.decode(par.substring(0, i), StandardCharsets.UTF_8),
                    URLDecoder.decode(par.substring(i + 1), StandardCharsets.UTF_8));
        }
        return m;
    }
}
