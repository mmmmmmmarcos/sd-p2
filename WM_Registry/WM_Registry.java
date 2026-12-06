import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.Executors;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;

/**
 * WM_Registry: registro de las Watering Stations (Release 2).
 *
 * Uso: java WM_Registry <puerto_https> [ruta_bd]
 *
 * API REST sobre HTTPS (TLS con el certificado autofirmado de certs/servidor.p12):
 *   GET    /api/registro                 WS dadas de alta [{id, ubicacion, fechaAlta}]   (lo usa WM_Central)
 *   GET    /api/registro/{id}            datos de una WS (nunca la credencial)
 *   PUT    /api/registro/{id}            ALTA  {"ubicacion":"..."} -> 201 {"credencial":"..."}
 *                                        Si ya existe solo se puede actualizar presentando su credencial
 *                                        (cabecera X-WS-Credencial): se actualiza la ubicacion y se rota la credencial.
 *   DELETE /api/registro/{id}            BAJA (cabecera X-WS-Credencial, o X-WM-Token de administrador)
 *   POST   /api/autenticacion            {"id","credencial"} -> 200 {"valida":true} | 401 (lo usa WM_Central)
 *
 * Seguridad:
 *  - Canal cifrado TLS: la credencial viaja siempre cifrada.
 *  - Token caducable: la credencial vale WM_TOKEN_MINUTOS minutos (60 por defecto). Caducada, /api/autenticacion
 *    responde 401 "caducada" y la WS la renueva con PUT /api/registro/{id} presentando la anterior (se rota).
 *  - La credencial se genera aleatoriamente (192 bits) y se devuelve UNA sola vez; en la BD solo se guarda
 *    su hash PBKDF2-HMAC-SHA256 con sal, asi que un robo de la BD no permite autenticarse.
 */
public class WM_Registry {
    static final java.util.regex.Pattern ID_VALIDO = java.util.regex.Pattern.compile("[A-Za-z0-9_-]{1,32}");
    private static final DateTimeFormatter FECHA = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static Connection conn;
    private static String tokenAdmin;
    /** Vida de cada credencial (token caducable), en minutos. Variable WM_TOKEN_MINUTOS (por defecto 60). */
    private static long minutosToken;

    public static void main(String[] args) throws Exception {
        int puerto;
        try {
            puerto = args.length >= 1 ? Integer.parseInt(args[0].trim()) : 8443;
        } catch (NumberFormatException e) {
            System.out.println("Uso: java WM_Registry <puerto_https> [ruta_bd]");
            System.exit(1);
            return;
        }
        String rutaBD = args.length >= 2 ? args[1] : "registry.db";
        tokenAdmin = Seguridad.env("WM_TOKEN_ADMIN", "admin-sd2627");
        try {
            minutosToken = Math.max(1, Long.parseLong(Seguridad.env("WM_TOKEN_MINUTOS", "60")));
        } catch (NumberFormatException e) {
            minutosToken = 60;
        }

        System.out.println("==============================================================");
        System.out.println("  WM_REGISTRY  -  Registro de estaciones (API REST HTTPS)");
        System.out.println("  Puerto HTTPS: " + puerto + " | BD: " + rutaBD + " | caducidad credenciales: " + minutosToken + " min");
        System.out.println("==============================================================");
        if (tokenAdmin.equals("admin-sd2627"))
            System.out.println("AVISO: WM_TOKEN_ADMIN tiene el valor por defecto. Definelo como variable de entorno.");

        abrirBD(rutaBD);
        SSLContext tls;
        try {
            tls = Seguridad.contextoServidor();
        } catch (Exception e) {
            log("ERROR: no se puede cargar el certificado TLS: " + e.getMessage());
            System.exit(2);
            return;
        }
        HttpsServer srv = HttpsServer.create(new InetSocketAddress(puerto), 0);
        srv.setHttpsConfigurator(new HttpsConfigurator(tls) {
            @Override
            public void configure(HttpsParameters params) {
                SSLParameters sp = getSSLContext().getDefaultSSLParameters();
                sp.setProtocols(new String[]{"TLSv1.3", "TLSv1.2"});   // nada de SSLv3 / TLS 1.0 / 1.1
                params.setSSLParameters(sp);
            }
        });
        srv.setExecutor(Executors.newFixedThreadPool(8));
        srv.createContext("/", WM_Registry::atender);
        srv.start();
        log("API REST escuchando en https://0.0.0.0:" + puerto + "/api/registro ("
                + contar() + " WS registradas)");
    }

    // ------------------------------------------------------------------ HTTP

    private static void atender(HttpExchange ex) throws IOException {
        int codigo;
        Object cuerpo;
        try {
            Object[] r = enrutar(ex);
            codigo = (Integer) r[0];
            cuerpo = r[1];
        } catch (IllegalArgumentException e) {
            codigo = 400;
            cuerpo = Json.mapa("error", e.getMessage());
        } catch (Exception e) {
            codigo = 500;
            cuerpo = Json.mapa("error", "Error interno: " + e);
        }
        byte[] b = Json.texto(cuerpo).getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().add("Content-Type", "application/json; charset=UTF-8");
        ex.getResponseHeaders().add("Cache-Control", "no-store");
        ex.sendResponseHeaders(codigo, b.length);
        try (OutputStream os = ex.getResponseBody()) { os.write(b); }
    }

    private static Object[] enrutar(HttpExchange ex) throws Exception {
        String metodo = ex.getRequestMethod().toUpperCase();
        List<String> p = new ArrayList<>();
        for (String s : ex.getRequestURI().getPath().split("/")) {
            if (!s.isEmpty()) p.add(URLDecoder.decode(s, StandardCharsets.UTF_8));
        }
        String ip = ip(ex);

        if (p.size() == 2 && p.get(0).equals("api") && p.get(1).equals("autenticacion") && "POST".equals(metodo)) {
            return autenticacion(cuerpo(ex), ip);
        }
        if (p.size() >= 2 && p.get(0).equals("api") && p.get(1).equals("registro")) {
            if (p.size() == 2) {
                if (!"GET".equals(metodo)) return r(405, Json.mapa("error", "Metodo no permitido"));
                return r(200, listar());
            }
            String id = p.get(2).trim().toUpperCase();
            if (!ID_VALIDO.matcher(id).matches()) {
                return r(400, Json.mapa("error", "ID de WS no valido (solo letras, numeros, '-' y '_', max. 32)"));
            }
            switch (metodo) {
                case "GET": {
                    Map<String, Object> e = buscar(id);
                    return e == null ? r(404, Json.mapa("error", id + " no esta registrada")) : r(200, publico(e));
                }
                case "PUT": return alta(id, cuerpo(ex), ex.getRequestHeaders().getFirst("X-WS-Credencial"), ip);
                case "DELETE": return baja(id, ex.getRequestHeaders().getFirst("X-WS-Credencial"),
                        ex.getRequestHeaders().getFirst("X-WM-Token"), ip);
                default: return r(405, Json.mapa("error", "Metodo no permitido"));
            }
        }
        if (p.isEmpty()) {
            return r(200, Json.mapa("servicio", "WM_Registry - WaterManagement (Release 2)", "recursos",
                    List.of("GET /api/registro", "GET|PUT|DELETE /api/registro/{id}", "POST /api/autenticacion")));
        }
        return r(404, Json.mapa("error", "Recurso no encontrado"));
    }

    /** PUT /api/registro/{id}: alta (o actualizacion con la credencial actual). */
    private static synchronized Object[] alta(String id, Map<String, Object> b, String credencialActual, String ip) {
        String ubicacion = Json.str(b, "ubicacion", "").replaceAll("[#;,|]", " ").trim();
        if (ubicacion.isEmpty() || ubicacion.length() > 60) {
            return r(400, Json.mapa("error", "Falta la ubicacion de la WS (maximo 60 caracteres)"));
        }
        String ipDeclarada = Json.str(b, "ip", "");
        String desde = ipDeclarada.isEmpty() || ipDeclarada.equals(ip) ? ip : ipDeclarada + " (via " + ip + ")";
        Map<String, Object> existente = buscar(id);
        String credencial = Seguridad.nuevaCredencial();
        String sal = Seguridad.nuevaSal();
        String hash = Seguridad.hashCredencial(credencial, sal);
        long caduca = System.currentTimeMillis() + minutosToken * 60_000;
        if (existente != null) {
            if (!Seguridad.credencialValida(credencialActual, (String) existente.get("sal"), (String) existente.get("hash"))) {
                auditar("AVISO", "ALTA_DENEGADA", id, desde, id + " ya esta registrada y no se ha presentado su credencial");
                return r(409, Json.mapa("error", id + " ya esta registrada. Para modificarla hay que presentar su credencial "
                        + "(o darla de baja primero)."));
            }
            ejecutar("UPDATE estaciones SET ubicacion = ?, hash = ?, sal = ?, fecha_mod = ?, ip_alta = ?, caduca = ? WHERE id = ?",
                    ubicacion, hash, sal, ahora(), desde, String.valueOf(caduca), id);
            auditar("INFO", "ACTUALIZACION", id, desde, id + " actualiza su registro (" + ubicacion + ") y rota su credencial"
                    + " (valida hasta " + fecha(caduca) + ")");
            return r(200, Json.mapa("id", id, "ubicacion", ubicacion, "credencial", credencial, "caduca", fecha(caduca),
                    "mensaje", "Registro actualizado. La credencial anterior deja de ser valida."));
        }
        ejecutar("INSERT INTO estaciones (id, ubicacion, hash, sal, fecha_alta, fecha_mod, ip_alta, caduca) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                id, ubicacion, hash, sal, ahora(), ahora(), desde, String.valueOf(caduca));
        auditar("INFO", "ALTA", id, desde, id + " dada de alta (" + ubicacion + "), credencial valida hasta " + fecha(caduca));
        return r(201, Json.mapa("id", id, "ubicacion", ubicacion, "credencial", credencial, "caduca", fecha(caduca),
                "mensaje", "WS dada de alta. Guarda la credencial: no se volvera a mostrar."));
    }

    /** DELETE /api/registro/{id}: baja con la credencial de la WS o el token de administrador. */
    private static synchronized Object[] baja(String id, String credencial, String token, String ip) {
        Map<String, Object> e = buscar(id);
        if (e == null) return r(404, Json.mapa("error", id + " no esta registrada"));
        boolean admin = Seguridad.iguales(token, tokenAdmin);
        if (!admin && !Seguridad.credencialValida(credencial, (String) e.get("sal"), (String) e.get("hash"))) {
            auditar("AVISO", "BAJA_DENEGADA", id, ip, "Intento de baja de " + id + " con credenciales no validas");
            return r(401, Json.mapa("error", "Credencial no valida"));
        }
        ejecutar("DELETE FROM estaciones WHERE id = ?", id);
        auditar("INFO", "BAJA", admin ? "ADMIN" : id, ip, id + " dada de baja" + (admin ? " por el administrador" : ""));
        return r(200, Json.mapa("id", id, "mensaje", id + " dada de baja en WM_Registry"));
    }

    /** POST /api/autenticacion: comprueba una credencial (WM_Central la usa en cada AUTH de un monitor). */
    private static Object[] autenticacion(Map<String, Object> b, String ip) {
        String id = Json.str(b, "id", "").trim().toUpperCase();
        String credencial = Json.str(b, "credencial", "");
        Map<String, Object> e = ID_VALIDO.matcher(id).matches() ? buscar(id) : null;
        if (e == null) {
            auditar("AVISO", "AUTENTICACION_KO", id, ip, id + " no esta registrada");
            return r(401, Json.mapa("valida", false, "motivo", id + " no esta registrada en WM_Registry"));
        }
        if (!Seguridad.credencialValida(credencial, (String) e.get("sal"), (String) e.get("hash"))) {
            auditar("AVISO", "AUTENTICACION_KO", id, ip, "Credencial incorrecta para " + id);
            return r(401, Json.mapa("valida", false, "motivo", "credencial incorrecta para " + id));
        }
        Long caduca = (Long) e.get("caduca");
        if (caduca != null && System.currentTimeMillis() > caduca) {
            auditar("AVISO", "TOKEN_CADUCADO", id, ip, "Credencial de " + id + " CADUCADA el " + fecha(caduca));
            return r(401, Json.mapa("valida", false, "caducada", true, "motivo", "credencial CADUCADA de " + id
                    + " (" + fecha(caduca) + "): hay que renovarla en WM_Registry"));
        }
        return r(200, Json.mapa("valida", true, "id", id, "ubicacion", e.get("ubicacion"), "fechaAlta", e.get("fechaAlta"),
                "caduca", caduca == null ? "" : fecha(caduca)));
    }

    // ------------------------------------------------------------------ SQLite

    private static void abrirBD(String ruta) throws SQLException {
        File f = new File(ruta).getAbsoluteFile();
        if (f.getParentFile() != null) f.getParentFile().mkdirs();
        conn = DriverManager.getConnection("jdbc:sqlite:" + f.getPath());
        try (Statement st = conn.createStatement()) {
            st.execute("PRAGMA busy_timeout = 5000");
            st.execute("CREATE TABLE IF NOT EXISTS estaciones (id TEXT PRIMARY KEY, ubicacion TEXT NOT NULL, " +
                    "hash TEXT NOT NULL, sal TEXT NOT NULL, fecha_alta TEXT NOT NULL, fecha_mod TEXT, ip_alta TEXT)");
            try {   // Release 2: caducidad de la credencial (ms). Las BD antiguas no tienen la columna
                st.execute("ALTER TABLE estaciones ADD COLUMN caduca TEXT");
            } catch (SQLException ignored) { }
            st.execute("CREATE TABLE IF NOT EXISTS auditoria (id INTEGER PRIMARY KEY AUTOINCREMENT, fecha TEXT NOT NULL, " +
                    "nivel TEXT NOT NULL, evento TEXT NOT NULL, actor TEXT, origen TEXT, descripcion TEXT)");
        }
    }

    private static synchronized List<Object> listar() throws SQLException {
        List<Object> l = new ArrayList<>();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT id, ubicacion, fecha_alta, ip_alta FROM estaciones ORDER BY id")) {
            while (rs.next()) {
                l.add(Json.mapa("id", rs.getString(1), "ubicacion", rs.getString(2), "fechaAlta", rs.getString(3),
                        "ipAlta", rs.getString(4)));
            }
        }
        return l;
    }

    private static synchronized Map<String, Object> buscar(String id) {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT id, ubicacion, hash, sal, fecha_alta, fecha_mod, ip_alta, caduca FROM estaciones WHERE id = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return null;
                return Json.mapa("id", rs.getString(1), "ubicacion", rs.getString(2), "hash", rs.getString(3),
                        "sal", rs.getString(4), "fechaAlta", rs.getString(5), "fechaMod", rs.getString(6), "ipAlta", rs.getString(7),
                        "caduca", rs.getString(8) == null ? null : Long.valueOf(rs.getString(8)));
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Error de base de datos: " + e.getMessage());
        }
    }

    /** Datos que se pueden mostrar (sin hash ni sal). */
    private static Map<String, Object> publico(Map<String, Object> e) {
        Long caduca = (Long) e.get("caduca");
        return Json.mapa("id", e.get("id"), "ubicacion", e.get("ubicacion"), "fechaAlta", e.get("fechaAlta"),
                "fechaModificacion", e.get("fechaMod"), "registrada", true,
                "credencialCaduca", caduca == null ? "" : fecha(caduca),
                "credencialCaducada", caduca != null && System.currentTimeMillis() > caduca);
    }

    private static synchronized int contar() throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM estaciones")) {
            return rs.next() ? rs.getInt(1) : 0;
        }
    }

    private static synchronized void ejecutar(String sql, String... params) {
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) ps.setString(i + 1, params[i]);
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new IllegalStateException("Error de base de datos: " + e.getMessage());
        }
    }

    // ------------------------------------------------------------------ utilidades

    private static void auditar(String nivel, String evento, String actor, String origen, String texto) {
        log("[" + evento + "] " + texto + " {" + origen + "}");
        try {
            ejecutar("INSERT INTO auditoria (fecha, nivel, evento, actor, origen, descripcion) VALUES (?, ?, ?, ?, ?, ?)",
                    ahora(), nivel, evento, actor, origen, texto);
        } catch (IllegalStateException e) {
            log("No se pudo guardar el evento de auditoria: " + e.getMessage());
        }
    }

    private static Object[] r(int codigo, Object cuerpo) {
        return new Object[]{codigo, cuerpo};
    }

    private static Map<String, Object> cuerpo(HttpExchange ex) throws IOException {
        String txt = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8).trim();
        return txt.isEmpty() ? new HashMap<>() : Json.objeto(txt);
    }

    private static String ip(HttpExchange ex) {
        return ex.getRemoteAddress().getAddress().getHostAddress();
    }

    private static String ahora() {
        return LocalDateTime.now().format(FECHA);
    }

    private static String fecha(long ms) {
        return LocalDateTime.ofInstant(java.time.Instant.ofEpochMilli(ms), java.time.ZoneId.systemDefault()).format(FECHA);
    }

    static synchronized void log(String msg) {
        System.out.println(LocalTime.now().format(DateTimeFormatter.ofPattern("HH:mm:ss")) + " [REGISTRY] " + msg);
    }
}
