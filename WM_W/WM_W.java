import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.*;

/**
 * WM_W: Weather Control Office (Release 2).
 *
 * Uso: java WM_W <url_api_central> [fichero_ciudades]
 *      La API key de OpenWeather va en la variable de entorno OPENWEATHER_API_KEY (no en la linea de comandos).
 *
 *  - Cada 4 s pide a API_Central la lista de WS y, para la ciudad de cada una, consulta el endpoint
 *    "Current weather data" de OpenWeather (https://api.openweathermap.org/data/2.5/weather).
 *  - Si la temperatura baja de 0 ºC o llueve (lluvia, llovizna, tormenta o nieve) notifica la ALERTA a WM_Central:
 *    PUT /api/alertas/{ws}. Cuando el clima vuelve a ser favorable la cancela: DELETE /api/alertas/{ws}.
 *    Ademas envia el clima de cada WS para el panel: PUT /api/clima/{ws}.
 *    Se autentica ante API_Central con la cabecera X-WM-Token (variable WM_TOKEN_CLIMA).
 *  - Las ciudades de cada WS estan en un fichero (WS-01=Alicante,ES) que se relee solo al modificarlo, y se
 *    pueden cambiar desde el menu SIN reiniciar nada. "SIM:-3" / "SIM:LLUVIA" simula el clima sin OpenWeather.
 */
public class WM_W {
    static final String RST = "\u001B[0m", ROJO = "\u001B[31m", VERDE = "\u001B[32m",
            AMARILLO = "\u001B[33m", CIAN = "\u001B[36m", GRIS = "\u001B[90m", NEGRITA = "\u001B[1m";
    static final String OPENWEATHER = "https://api.openweathermap.org/data/2.5/weather";
    static final long PERIODO_MS = 4000;

    static String api, apiKey, token;
    static File fichero;
    static long modificado = -1;
    /** WS -> ciudad ("*" = ciudad por defecto). Protegido por su propio monitor. */
    static final Map<String, String> ciudades = new TreeMap<>();
    /** WS -> ultimo resultado mostrado (para escribir solo los cambios). */
    static final Map<String, String> ultimo = new java.util.concurrent.ConcurrentHashMap<>();
    static volatile boolean centralOk = true;
    static final Set<String> erroresAvisados = new HashSet<>();
    static final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(4)).build();

    /** Resultado de consultar el clima de una ciudad. */
    static final class Clima {
        String ciudad, descripcion = "", error, motivo = "";
        Double temperatura;
        boolean alerta;
    }

    public static void main(String[] args) {
        if (args.length < 1) {
            System.out.println("Uso: java WM_W <url_api_central> [fichero_ciudades]   (API key: variable OPENWEATHER_API_KEY)");
            System.exit(1);
        }
        api = args[0].trim().replaceAll("/+$", "");
        if (!api.startsWith("http")) api = "http://" + api;
        apiKey = env("OPENWEATHER_API_KEY", null);
        fichero = new File(args.length >= 2 ? args[1] : "ciudades.txt");
        token = env("WM_TOKEN_CLIMA", "clima-sd2627");

        System.out.println(NEGRITA + CIAN + "==============================================");
        System.out.println("  WM_W  -  Weather Control Office");
        System.out.println("  API_Central: " + api);
        System.out.println("  OpenWeather: " + (apiKey == null || apiKey.isBlank() ? "SIN API KEY (solo ciudades SIM:...)" : "API key configurada"));
        System.out.println("  Ciudades: " + fichero.getAbsolutePath());
        System.out.println("==============================================" + RST);

        if (!fichero.exists()) guardarFichero();
        recargar(true);
        Thread t = new Thread(() -> {
            while (true) {
                long ini = System.currentTimeMillis();
                try { ciclo(); } catch (Exception e) { log(ROJO + "Error en el ciclo: " + e); }
                dormir(Math.max(200, PERIODO_MS - (System.currentTimeMillis() - ini)));
            }
        }, "clima");
        t.setDaemon(true);
        t.start();
        menu();
    }

    // ------------------------------------------------------------------ ciclo cada 4 s

    @SuppressWarnings("unchecked")
    static void ciclo() {
        recargar(false);
        List<Object> lista;
        try {
            HttpResponse<String> r = peticion("GET", api + "/api/estaciones", null);
            if (r.statusCode() != 200) throw new IOException("respuesta " + r.statusCode());
            lista = Json.lista(r.body());
            if (!centralOk) log(VERDE + "Conexion con API_Central recuperada");
            centralOk = true;
        } catch (Exception e) {
            if (centralOk) log(ROJO + NEGRITA + "Imposible conectar con API_Central (" + api + "): " + e.getMessage() + ". Reintentando...");
            centralOk = false;
            return;
        }
        Map<String, Clima> cache = new HashMap<>();   // una consulta por ciudad y ciclo
        for (Object o : lista) {
            if (!(o instanceof Map)) continue;
            Map<String, Object> ws = (Map<String, Object>) o;
            String id = Json.str(ws, "id", "");
            boolean alertaEnCentral = Json.bool(Json.sub(ws, "alerta"), "activa");
            String ciudad = ciudadDe(id);
            if (ciudad == null) {
                mostrar(id, GRIS + id + ": sin ciudad asignada (usa C " + id + " <ciudad>)");
                continue;
            }
            Clima c = cache.computeIfAbsent(ciudad, WM_W::consultar);
            if (c.error != null) {
                mostrar(id, ROJO + id + " (" + ciudad + "): " + c.error);
                try {   // la Central y el Front muestran que no hay acceso al clima de esta WS
                    peticion("PUT", api + "/api/clima/" + id, Json.texto(Json.mapa("ciudad", ciudad, "error", c.error)));
                } catch (IOException e) {
                    log(ROJO + "Error notificando a API_Central: " + e.getMessage());
                    return;
                }
                continue;   // sin datos fiables no se cambia el estado de la alerta
            }
            try {
                peticion("PUT", api + "/api/clima/" + id, Json.texto(Json.mapa("ciudad", c.ciudad, "temperatura", c.temperatura,
                        "descripcion", c.descripcion, "alerta", c.alerta, "motivo", c.motivo)));
                if (c.alerta && !alertaEnCentral) {
                    HttpResponse<String> r = peticion("PUT", api + "/api/alertas/" + id, Json.texto(Json.mapa("motivo", c.motivo,
                            "ciudad", c.ciudad, "temperatura", c.temperatura)));
                    if (r.statusCode() == 200) log(ROJO + NEGRITA + "ALERTA notificada a WM_Central -> " + id + ": " + c.motivo);
                    else log(ROJO + "API_Central rechazo la alerta de " + id + " (" + r.statusCode() + "): " + r.body());
                } else if (!c.alerta && alertaEnCentral) {
                    HttpResponse<String> r = peticion("DELETE", api + "/api/alertas/" + id, null);
                    if (r.statusCode() == 200) log(VERDE + NEGRITA + "Alerta CANCELADA en WM_Central -> " + id + ": clima favorable en " + c.ciudad);
                    else log(ROJO + "API_Central rechazo la cancelacion de " + id + " (" + r.statusCode() + "): " + r.body());
                }
            } catch (IOException e) {
                log(ROJO + "Error notificando a API_Central: " + e.getMessage());
                return;
            }
            mostrar(id, (c.alerta ? ROJO + NEGRITA : VERDE) + id + " (" + c.ciudad + "): "
                    + String.format(Locale.ROOT, "%.1f", c.temperatura) + " ºC, " + c.descripcion
                    + (c.alerta ? " -> ALERTA: " + c.motivo : " -> apto para regar"));
        }
    }

    /** Consulta OpenWeather (o simula con SIM:...). Nunca lanza excepciones: el error va en Clima.error. */
    @SuppressWarnings("unchecked")
    static Clima consultar(String ciudad) {
        Clima c = new Clima();
        c.ciudad = ciudad;
        if (ciudad.toUpperCase().startsWith("SIM:")) {
            String v = ciudad.substring(4).trim().toUpperCase();
            c.ciudad = "Simulada";
            if (v.startsWith("LLUVIA")) { c.temperatura = 12.0; c.descripcion = "lluvia (simulada)"; c.alerta = true; c.motivo = "Lluvia en la zona (simulada)"; }
            else {
                try { c.temperatura = Double.parseDouble(v.replace(',', '.')); }
                catch (NumberFormatException e) { c.error = "simulacion no valida (usa SIM:-3 o SIM:LLUVIA)"; return c; }
                c.descripcion = "simulada";
                evaluar(c, false);
            }
            return c;
        }
        if (apiKey == null || apiKey.isBlank()) { c.error = "falta la API key de OpenWeather"; return c; }
        try {
            String url = OPENWEATHER + "?q=" + URLEncoder.encode(ciudad, StandardCharsets.UTF_8)
                    + "&appid=" + URLEncoder.encode(apiKey, StandardCharsets.UTF_8) + "&units=metric&lang=es";
            HttpResponse<String> r = http.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(6)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            if (r.statusCode() == 401) { c.error = "API key de OpenWeather no valida (las nuevas tardan hasta 2 h en activarse)"; return c; }
            if (r.statusCode() == 404) { c.error = "ciudad no encontrada en OpenWeather"; return c; }
            if (r.statusCode() == 429) { c.error = "limite de llamadas de OpenWeather superado"; return c; }
            if (r.statusCode() != 200) { c.error = "OpenWeather respondio " + r.statusCode(); return c; }
            Map<String, Object> j = Json.objeto(r.body());
            c.temperatura = Json.num(Json.sub(j, "main"), "temp");          // "main": {"temp": ...}
            if (c.temperatura == null) { c.error = "respuesta de OpenWeather sin temperatura"; return c; }
            c.ciudad = Json.str(j, "name", ciudad);
            String principal = "";
            Object w = j.get("weather");
            if (w instanceof List && !((List<Object>) w).isEmpty() && ((List<Object>) w).get(0) instanceof Map) {
                Map<String, Object> w0 = (Map<String, Object>) ((List<Object>) w).get(0);
                principal = Json.str(w0, "main", "");
                c.descripcion = Json.str(w0, "description", principal);
            }
            boolean lluvia = j.containsKey("rain") || j.containsKey("snow")
                    || List.of("Rain", "Drizzle", "Thunderstorm", "Snow").contains(principal);
            evaluar(c, lluvia);
        } catch (IOException | RuntimeException e) {
            c.error = "imposible consultar OpenWeather (" + e.getMessage() + ")";
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            c.error = "interrumpido";
        }
        return c;
    }

    /** Regla de viabilidad: helada (< 0 ºC) o lluvia -> no se riega. */
    static void evaluar(Clima c, boolean lluvia) {
        if (c.temperatura < 0) {
            c.alerta = true;
            c.motivo = String.format(Locale.ROOT, "Helada: %.1f ºC en %s", c.temperatura, c.ciudad);
        } else if (lluvia) {
            c.alerta = true;
            c.motivo = "Lluvia en " + c.ciudad + " (" + c.descripcion + ")";
        }
    }

    // ------------------------------------------------------------------ ciudades (fichero + menu)

    static String ciudadDe(String ws) {
        synchronized (ciudades) {
            String c = ciudades.get(ws);
            return c != null ? c : ciudades.get("*");
        }
    }

    /** Relee el fichero si ha cambiado (se puede editar a mano con el sistema en marcha). */
    static void recargar(boolean forzar) {
        long m = fichero.lastModified();
        if (!forzar && m == modificado) return;
        modificado = m;
        Map<String, String> nuevo = new TreeMap<>();
        try {
            for (String l : Files.readAllLines(fichero.toPath(), StandardCharsets.UTF_8)) {
                l = l.replace("﻿", "").trim();   // BOM de UTF-8 (Bloc de notas / PowerShell lo añaden)
                if (l.isEmpty() || l.startsWith("#") || l.startsWith("//")) continue;
                int i = l.indexOf('=');
                if (i <= 0) continue;
                nuevo.put(l.substring(0, i).trim().toUpperCase(), l.substring(i + 1).trim());
            }
        } catch (IOException e) {
            log(ROJO + "No se puede leer " + fichero + ": " + e.getMessage());
            return;
        }
        synchronized (ciudades) {
            ciudades.clear();
            ciudades.putAll(nuevo);
        }
        ultimo.clear();
        log(CIAN + "Ciudades cargadas de " + fichero.getName() + ": " + nuevo);
    }

    static void guardarFichero() {
        StringBuilder sb = new StringBuilder();
        sb.append("# Ciudad de cada estacion (WS=Ciudad[,PAIS]). Se relee automaticamente al guardar este fichero.\n");
        sb.append("# * = ciudad por defecto para las WS que no aparecen.\n");
        sb.append("# SIM:<temperatura> o SIM:LLUVIA simula el clima sin consultar OpenWeather (pruebas).\n");
        synchronized (ciudades) {
            for (Map.Entry<String, String> e : ciudades.entrySet()) sb.append(e.getKey()).append('=').append(e.getValue()).append('\n');
        }
        try {
            if (fichero.getAbsoluteFile().getParentFile() != null) fichero.getAbsoluteFile().getParentFile().mkdirs();
            Files.writeString(fichero.toPath(), sb.toString(), StandardCharsets.UTF_8);
            modificado = fichero.lastModified();
        } catch (IOException e) {
            log(ROJO + "No se pudo guardar " + fichero + ": " + e.getMessage());
        }
    }

    private static void menu() {
        imprimirMenu();
        Scanner sc = new Scanner(System.in);
        while (sc.hasNextLine()) {
            String linea = sc.nextLine().trim();
            if (linea.isEmpty()) continue;
            String[] in = linea.split("\\s+", 3);
            switch (in[0].toUpperCase()) {
                case "C":
                    if (in.length < 3) { log(AMARILLO + "Formato: C WS-01 Madrid,ES   (o C * Alicante,ES para la ciudad por defecto)"); break; }
                    synchronized (ciudades) { ciudades.put(in[1].toUpperCase(), in[2].trim()); }
                    guardarFichero();
                    ultimo.remove(in[1].toUpperCase());
                    log(VERDE + "Ciudad de " + in[1].toUpperCase() + " -> " + in[2].trim() + " (se aplica en el siguiente ciclo)");
                    break;
                case "B":
                    if (in.length < 2) { log(AMARILLO + "Formato: B WS-01"); break; }
                    synchronized (ciudades) { ciudades.remove(in[1].toUpperCase()); }
                    guardarFichero();
                    log("Asignacion de " + in[1].toUpperCase() + " eliminada (usara la ciudad por defecto)");
                    break;
                case "L":
                    synchronized (ciudades) { log("Ciudades: " + ciudades); }
                    ultimo.clear();   // vuelve a mostrar el clima de todas en el siguiente ciclo
                    break;
                case "R":
                    recargar(true);
                    break;
                case "S":
                    log("Saliendo...");
                    System.exit(0);
                    break;
                default:
                    imprimirMenu();
            }
        }
        while (true) dormir(60_000);   // sin teclado (contenedor sin -it)
    }

    private static void imprimirMenu() {
        System.out.println(NEGRITA + "\n--- MENU WM_W (oficina meteorologica) ---" + RST);
        System.out.println(" C <ws> <ciudad>   Asignar ciudad a una WS (ej. C WS-01 Moscow,RU | C WS-02 SIM:-3 | C * Alicante,ES)");
        System.out.println(" B <ws>            Quitar la ciudad de una WS (usa la de *)");
        System.out.println(" L                 Ver ciudades y volver a mostrar el clima");
        System.out.println(" R                 Releer el fichero de ciudades");
        System.out.println(" S                 Salir");
    }

    // ------------------------------------------------------------------ utilidades

    static HttpResponse<String> peticion(String metodo, String url, String json) throws IOException {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(6))
                .header("X-WM-Token", token).header("Accept", "application/json");
        if (json != null) b.header("Content-Type", "application/json; charset=UTF-8");
        b.method(metodo, json == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8));
        try {
            return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrumpido");
        }
    }

    /** Escribe el estado de una WS solo si ha cambiado desde la ultima vez. */
    static void mostrar(String ws, String texto) {
        if (texto.equals(ultimo.get(ws))) return;
        ultimo.put(ws, texto);
        log(texto);
    }

    static String env(String nombre, String def) {
        String v = System.getenv(nombre);
        return v == null || v.isBlank() ? def : v.trim();
    }

    static void dormir(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
    }

    static synchronized void log(String msg) {
        System.out.println(GRIS + LocalTime.now().format(DateTimeFormatter.ofPattern("HH:mm:ss")) + RST + " [WM_W] " + msg + RST);
    }
}
