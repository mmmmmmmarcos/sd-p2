import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.security.GeneralSecurityException;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.Scanner;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;

/**
 * WM_WS_M: Monitor de una Watering Station (Release 2).
 *
 * Uso: java WM_WS_M <puerto_para_engine> <ip_central:puerto> <ip_registry:puerto> <id_WS> [ubicacion]
 *
 * Menu:
 *   R [ubicacion]  Alta en WM_Registry por HTTPS: devuelve la credencial (se guarda en datos/credencial_<id>.txt)
 *   A              Autenticarse en WM_Central (TLS) y obtener la clave de cifrado simetrico. Necesario tras una
 *                  revocacion de claves ("restaurar claves" en la Central).
 *   B / C / E / S  Baja en WM_Registry / consultar el registro / ver estado / salir
 *
 * Token caducable: la credencial de WM_Registry caduca (WM_TOKEN_MINUTOS en el Registry). Si la Central deniega por
 * credencial CADUCADA, el monitor la renueva solo en WM_Registry y se vuelve a autenticar.
 * Hilo "central": socket TLS con WM_Central. AUTH#id#credencial -> recibe la clave AES de la WS. Despues envia
 *                 cada segundo HEALTH con la salud del engine CIFRADA con esa clave. Si la red cae, reintenta
 *                 cada 3 s con la misma credencial; si la Central DENIEGA o REVOCA las claves, espera a la opcion A.
 * Hilo "engine":  servidor de sockets para el engine. Cada segundo le envia STATUS (con la clave para que cifre
 *                 sus mensajes con la Central) y espera OK/KO. Sin respuesta (2.5 s) o KO -> averia/fuga.
 */
public class WM_WS_M {
    static final String RST = "\u001B[0m", ROJO = "\u001B[31m", VERDE = "\u001B[32m",
            AMARILLO = "\u001B[33m", CIAN = "\u001B[36m", GRIS = "\u001B[90m", NEGRITA = "\u001B[1m";

    static String idWS;
    static String ubicacion;
    static String hostCentral, urlRegistry;
    static int puertoCentral;
    static volatile String saludEngine = "ENGINE_KO";  // OK_IDLE | OK_REGANDO | FUGA | ENGINE_KO
    /** ACTIVA | BLOQUEADA | ALERTA_CLIMA | SIN_CENTRAL | NO_AUTENTICADA | REVOCADA */
    static volatile String estadoCentral = "NO_AUTENTICADA";
    static volatile String credencial;          // de WM_Registry
    static volatile String clave;               // clave AES de la WS (la entrega WM_Central al autenticarse)
    static volatile boolean conectar = false;   // mantener la sesion con la Central (reconecta sola si cae la red)
    static volatile boolean forzado = false;    // la sesion actual se cierra a proposito (re-autenticacion)
    static volatile Socket sesion;              // socket TLS actual con la Central
    static SSLContext tls;
    static File ficheroCredencial;
    static final String IP_LOCAL = Seguridad.ipLocal();

    public static void main(String[] args) {
        String uso = "Uso: java WM_WS_M <puerto_para_engine> <ip_central:puerto> <ip_registry:puerto> <id_WS> [ubicacion]";
        if (args.length < 4) {
            System.out.println(uso);
            System.exit(1);
        }
        int puertoEngine;
        try {
            puertoEngine = Integer.parseInt(args[0].trim());
            String[] hp = args[1].split(":");
            hostCentral = hp[0];
            puertoCentral = Integer.parseInt(hp[1].trim());
            String reg = args[2].trim();
            urlRegistry = (reg.startsWith("https://") ? reg : "https://" + reg).replaceAll("/+$", "");
        } catch (RuntimeException e) {
            System.out.println("Parametros no validos: el puerto del engine debe ser un numero y la Central/Registry ip:puerto.");
            System.out.println(uso);
            System.exit(1);
            return;
        }
        idWS = args[3].trim().toUpperCase();
        if (!idWS.matches("[A-Za-z0-9_-]{1,32}")) {
            System.out.println("ID de WS no valido: '" + idWS + "' (solo letras, numeros, '-' y '_', max. 32)");
            System.exit(1);
        }
        ubicacion = args.length >= 5 ? String.join(" ", java.util.Arrays.copyOfRange(args, 4, args.length)).trim() : null;

        System.out.println(NEGRITA + CIAN + "==============================================");
        System.out.println("  WM_WS_M  -  MONITOR de la estacion " + idWS);
        System.out.println("  Central: " + hostCentral + ":" + puertoCentral + " (TLS)  |  Registry: " + urlRegistry);
        System.out.println("  Puerto engine: " + puertoEngine + "  |  IP: " + IP_LOCAL);
        System.out.println("==============================================" + RST);

        try {
            tls = Seguridad.contextoCliente();
        } catch (Exception e) {
            log(ROJO + "No se puede cargar el certificado de confianza (certs/confianza.p12): " + e.getMessage());
            System.exit(3);
            return;
        }

        // El puerto del engine se abre ANTES de hablar con Central: si esta ocupado, el monitor muere enseguida
        ServerSocket ss;
        try {
            ss = new ServerSocket();
            ss.setReuseAddress(true);
            ss.bind(new InetSocketAddress(puertoEngine));
        } catch (IOException e) {
            log(ROJO + "No se puede abrir el puerto " + puertoEngine + " para el engine: " + e.getMessage());
            System.exit(3);
            return;
        }
        hilo("engine", () -> servidorEngine(ss, puertoEngine));
        hilo("central", WM_WS_M::bucleCentral);

        ficheroCredencial = new File(Seguridad.env("WM_DATOS", "datos"), "credencial_" + idWS + ".txt");
        cargarCredencial();
        if (credencial != null) {
            log(VERDE + "Credencial de WM_Registry encontrada (" + ficheroCredencial.getPath() + "). Autenticando en WM_Central...");
            conectar = true;
        } else if (ubicacion != null && "1".equals(System.getenv("WM_AUTOREGISTRO"))) {
            log(CIAN + "Sin credenciales: alta automatica en WM_Registry (WM_AUTOREGISTRO=1)");
            registrar(ubicacion);
        } else {
            log(AMARILLO + NEGRITA + "Esta WS no tiene credenciales: date de alta en WM_Registry con la opcion R "
                    + "(o prueba A para ver como WM_Central te deniega la autenticacion).");
        }
        menu();
    }

    // ------------------------------------------------------------------ menu

    private static void menu() {
        imprimirMenu();
        Scanner sc = new Scanner(System.in);
        while (sc.hasNextLine()) {
            String linea = sc.nextLine().trim();
            String[] in = linea.split("\\s+", 2);
            switch (in[0].toUpperCase()) {
                case "R": {
                    String ubi = in.length > 1 ? in[1].trim() : null;
                    if (ubi == null || ubi.isEmpty()) ubi = ubicacion;
                    if (ubi == null) {
                        System.out.print("Ubicacion de la estacion: ");
                        if (!sc.hasNextLine()) return;
                        ubi = sc.nextLine().trim();
                    }
                    if (ubi.isEmpty()) { log(AMARILLO + "Falta la ubicacion."); break; }
                    registrar(ubi);
                    break;
                }
                case "A": autenticar(); break;
                case "B": baja(); break;
                case "C": consultar(); break;
                case "E": imprimirEstado(); break;
                case "S":
                    log("Saliendo...");
                    System.exit(0);
                    break;
                case "": break;
                default: imprimirMenu();
            }
        }
        // stdin cerrado (p.ej. contenedor sin -it): seguimos funcionando sin menu
        while (true) dormir(60_000);
    }

    private static void imprimirMenu() {
        System.out.println(NEGRITA + "\n--- MENU MONITOR " + idWS + " ---" + RST);
        System.out.println(" R [ubicacion]  Alta en WM_Registry (HTTPS) y autenticacion en WM_Central");
        System.out.println(" A              Autenticarse en WM_Central (obtener claves nuevas tras una revocacion)");
        System.out.println(" B              Baja en WM_Registry");
        System.out.println(" C              Consultar mi registro en WM_Registry");
        System.out.println(" E              Ver estado");
        System.out.println(" S              Salir");
        System.out.println("(escribe la letra y pulsa Enter)");
    }

    // ------------------------------------------------------------------ WM_Registry (API REST sobre HTTPS)

    private static void registrar(String ubi) {
        log(CIAN + "Conectando con WM_Registry por HTTPS (" + urlRegistry + ")...");
        try {
            String cuerpo = Json.texto(Json.mapa("ubicacion", ubi, "ip", IP_LOCAL));
            String[] r = Seguridad.http(tls, "PUT", urlRegistry + "/api/registro/" + idWS, cuerpo,
                    "X-WS-Credencial", credencial);
            Map<String, Object> m = Json.objeto(r[1]);
            if ("201".equals(r[0]) || "200".equals(r[0])) {
                guardarCredencial(Json.str(m, "credencial", ""));
                ubicacion = ubi;
                log(VERDE + NEGRITA + ("201".equals(r[0]) ? "ALTA en WM_Registry correcta" : "Registro actualizado en WM_Registry")
                        + ": " + idWS + " (" + ubi + "). Credencial recibida por el canal cifrado y guardada"
                        + (Json.str(m, "caduca", "").isEmpty() ? "." : " (caduca: " + Json.str(m, "caduca", "") + ")."));
                log(CIAN + "Autenticando en WM_Central con la nueva credencial...");
                reautenticar();
            } else if ("409".equals(r[0])) {
                log(ROJO + NEGRITA + "WM_Registry: " + Json.str(m, "error", "ya registrada"));
            } else {
                log(ROJO + "WM_Registry rechazo el alta (" + r[0] + "): " + Json.str(m, "error", r[1]));
            }
        } catch (IOException | RuntimeException e) {
            log(ROJO + NEGRITA + "Imposible conectar con WM_Registry: " + e.getMessage());
        }
    }

    /** Renueva una credencial caducada: PUT al Registry con la credencial anterior (se rota) y nueva autenticacion. */
    private static void renovar() {
        String ubi = ubicacion;
        if (ubi == null || ubi.isEmpty()) {   // arrancado sin ubicacion: se toma la registrada
            try {
                String[] r = Seguridad.http(tls, "GET", urlRegistry + "/api/registro/" + idWS, null);
                if ("200".equals(r[0])) ubi = Json.str(Json.objeto(r[1]), "ubicacion", null);
            } catch (IOException | RuntimeException e) {
                log(ROJO + NEGRITA + "WM_Registry no responde: no se puede renovar la credencial (" + e.getMessage() + ")");
                return;
            }
        }
        if (ubi == null || ubi.isEmpty()) { log(ROJO + "No se puede renovar: falta la ubicacion. Usa R <ubicacion>."); return; }
        registrar(ubi);
    }

    private static void baja() {
        if (credencial == null) { log(AMARILLO + "Esta WS no tiene credenciales: no esta dada de alta."); return; }
        try {
            String[] r = Seguridad.http(tls, "DELETE", urlRegistry + "/api/registro/" + idWS, null, "X-WS-Credencial", credencial);
            if ("200".equals(r[0]) || "404".equals(r[0])) {
                borrarCredencial();
                conectar = false;
                clave = null;
                cerrarSesion();
                estadoCentral = "NO_AUTENTICADA";
                log(AMARILLO + NEGRITA + "BAJA en WM_Registry: " + idWS + " ya no puede autenticarse en WM_Central.");
            } else {
                log(ROJO + "WM_Registry rechazo la baja (" + r[0] + "): " + Json.str(Json.objeto(r[1]), "error", r[1]));
            }
        } catch (IOException | RuntimeException e) {
            log(ROJO + NEGRITA + "Imposible conectar con WM_Registry: " + e.getMessage());
        }
    }

    private static void consultar() {
        try {
            String[] r = Seguridad.http(tls, "GET", urlRegistry + "/api/registro/" + idWS, null);
            Map<String, Object> m = Json.objeto(r[1]);
            if ("200".equals(r[0])) {
                log(VERDE + "WM_Registry: " + idWS + " registrada | ubicacion: " + Json.str(m, "ubicacion", "?")
                        + " | alta: " + Json.str(m, "fechaAlta", "?") + " | credencial local: " + (credencial != null ? "SI" : "NO")
                        + (Json.str(m, "credencialCaduca", "").isEmpty() ? "" : " | caduca: " + Json.str(m, "credencialCaduca", "")
                        + (Json.bool(m, "credencialCaducada") ? " (CADUCADA)" : "")));
            } else {
                log(AMARILLO + "WM_Registry: " + Json.str(m, "error", r[0]) + " | credencial local: " + (credencial != null ? "SI" : "NO"));
            }
        } catch (IOException | RuntimeException e) {
            log(ROJO + "Imposible conectar con WM_Registry: " + e.getMessage());
        }
    }

    private static void cargarCredencial() {
        try {
            if (ficheroCredencial.isFile()) {
                String c = Files.readString(ficheroCredencial.toPath(), StandardCharsets.UTF_8).trim();
                credencial = c.isEmpty() ? null : c;
            }
        } catch (IOException e) {
            log(ROJO + "No se pudo leer la credencial: " + e.getMessage());
        }
    }

    private static void guardarCredencial(String c) {
        credencial = c.isEmpty() ? null : c;
        try {
            if (ficheroCredencial.getParentFile() != null) ficheroCredencial.getParentFile().mkdirs();
            Files.writeString(ficheroCredencial.toPath(), c, StandardCharsets.UTF_8);
            ficheroCredencial.setReadable(false, false);   // solo el propietario puede leerla
            ficheroCredencial.setReadable(true, true);
        } catch (IOException e) {
            log(ROJO + "No se pudo guardar la credencial en disco (se usara solo en esta sesion): " + e.getMessage());
        }
    }

    private static void borrarCredencial() {
        credencial = null;
        if (!ficheroCredencial.delete() && ficheroCredencial.exists()) log(ROJO + "No se pudo borrar " + ficheroCredencial);
    }

    // ------------------------------------------------------------------ conexion con Central (TLS)

    /** Opcion A: (re)autenticarse en la Central. Si hay una sesion abierta se cierra y se abre otra. */
    private static void autenticar() {
        if (credencial == null) {
            log(AMARILLO + "Sin credenciales de WM_Registry: se intenta igualmente (la Central debe denegarlo)...");
        } else {
            log(CIAN + "Autenticando en WM_Central para obtener claves...");
        }
        reautenticar();
    }

    private static void reautenticar() {
        if (sesion != null) {
            forzado = true;
            cerrarSesion();
        }
        conectar = true;
    }

    private static void cerrarSesion() {
        Socket s = sesion;
        if (s != null) try { s.close(); } catch (IOException ignored) { }
    }

    private static void bucleCentral() {
        boolean avisado = false;
        while (true) {
            if (!conectar) { dormir(300); continue; }
            String cred = credencial;
            try (SSLSocket s = (SSLSocket) tls.getSocketFactory().createSocket()) {
                s.connect(new InetSocketAddress(hostCentral, puertoCentral), 3000);
                s.setSoTimeout(5000);
                s.startHandshake();
                sesion = s;
                if (!conectar) continue;   // baja mientras se conectaba
                Protocolo p = new Protocolo(s.getInputStream(), s.getOutputStream());
                if (!avisado) log(GRIS + "Canal cifrado con WM_Central: " + s.getSession().getProtocol() + " / "
                        + s.getSession().getCipherSuite());

                String r = p.peticion("AUTH#" + idWS + "#" + (cred == null ? "" : cred) + "#" + IP_LOCAL);
                if (r.startsWith("TEMPORAL#")) {
                    // WM_Central no puede verificar la credencial ahora mismo (WM_Registry caido): reintentar
                    throw new IOException("WM_Central no puede verificar la credencial: " + campo(r, 1));
                }
                if (!r.startsWith("OK")) {
                    conectar = false;
                    clave = null;
                    estadoCentral = "NO_AUTENTICADA";
                    log(ROJO + NEGRITA + "AUTENTICACION DENEGADA por WM_Central: " + campo(r, 1));
                    if (cred != null && r.toUpperCase().contains("CADUCADA")) {
                        // Token caducado: se renueva en WM_Registry (presentando el anterior) y se vuelve a autenticar
                        log(AMARILLO + NEGRITA + "Credencial CADUCADA: renovandola en WM_Registry...");
                        hilo("renovar", WM_WS_M::renovar);
                        continue;
                    }
                    log(AMARILLO + (cred == null ? "Date de alta con la opcion R y la WS se autenticara sola."
                            : "Revisa tu registro (C) o vuelve a intentarlo con A."));
                    continue;
                }
                String nueva = campo(r, 2);
                if (!nueva.equals(clave)) {
                    log(VERDE + "Clave de cifrado simetrico recibida de WM_Central (huella " + Seguridad.huella(nueva)
                            + "). Se entrega al engine.");
                }
                clave = nueva;
                cambiarEstadoCentral(campo(r, 1));
                log(VERDE + NEGRITA + "Autenticado en WM_Central como " + idWS + RST);
                avisado = false;

                String saludEnviada = "";
                while (conectar) {
                    String salud = saludEngine;
                    r = p.peticion("HEALTH#" + idWS + "#" + Seguridad.cifrar(clave, salud, idWS));
                    if (r.startsWith("KO#CLAVE")) {
                        clave = null;
                        conectar = false;
                        estadoCentral = "REVOCADA";
                        log(ROJO + NEGRITA + "WM_Central ha REVOCADO las claves de esta WS (" + campo(r, 1)
                                + "): FUERA DE SERVICIO. Usa la opcion A para re-autenticarte y obtener claves nuevas.");
                        break;
                    }
                    if (!r.startsWith("OK")) throw new IOException("Central rechazo el latido: " + r);
                    cambiarEstadoCentral(campo(r, 1));
                    if (!salud.equals(saludEnviada)) {
                        log("Estado notificado a Central: " + describir(salud));
                        saludEnviada = salud;
                    }
                    Thread.sleep(1000);
                }
            } catch (IOException e) {
                if (forzado || (e instanceof SocketException && !conectar)) {
                    // Cerrada a proposito (re-autenticacion o baja): no es un fallo. Se espera 1 s para que la
                    // Central detecte el cierre de la sesion anterior y no tome la nueva por un monitor duplicado.
                    forzado = false;
                    dormir(1000);
                } else {
                    if (!"REVOCADA".equals(estadoCentral) && conectar) estadoCentral = "SIN_CENTRAL";
                    if (!avisado) {
                        log(ROJO + NEGRITA + "Imposible conectar con WM_Central (" + e.getMessage()
                                + "). Reintentando cada 3 s..." + RST);
                        avisado = true;
                    }
                    dormir(3000);
                }
            } catch (GeneralSecurityException e) {
                log(ROJO + "Error de cifrado: " + e.getMessage());
                clave = null;
                dormir(3000);
            } catch (InterruptedException e) {
                return;
            } finally {
                sesion = null;
            }
        }
    }

    private static void cambiarEstadoCentral(String nuevo) {
        if (!nuevo.equals(estadoCentral)) {
            estadoCentral = nuevo;
            if ("BLOQUEADA".equals(nuevo)) log(AMARILLO + NEGRITA + "WM_Central ha BLOQUEADO la estacion (Out of Service)");
            else if ("ALERTA_CLIMA".equals(nuevo)) log(AMARILLO + NEGRITA + "ALERTA CLIMATICA (WM_W): el riego en curso "
                    + "terminara con normalidad y despues la estacion queda FUERA DE SERVICIO");
            else if ("ACTIVA".equals(nuevo)) log(VERDE + "Estacion ACTIVA en WM_Central");
        }
    }

    // ------------------------------------------------------------------ servidor para el engine

    private static void servidorEngine(ServerSocket servidor, int puerto) {
        try (ServerSocket ss = servidor) {
            log("Esperando conexion del engine (WM_WS_E) en el puerto " + puerto + "...");
            while (true) {
                try (Socket s = ss.accept()) {
                    s.setSoTimeout(2500);
                    Protocolo p = new Protocolo(s.getInputStream(), s.getOutputStream());
                    log(VERDE + "Engine conectado desde " + s.getInetAddress().getHostAddress() + ". Comprobando su salud cada segundo.");
                    while (true) {
                        // STATUS#idWS#estadoCentral#clave  (enlace local monitor-engine; "-" = sin clave)
                        String k = clave;
                        String r = p.peticion("STATUS#" + idWS + "#" + estadoCentral + "#" + (k == null ? "-" : k));
                        String nueva;
                        if (r.startsWith("OK#REGANDO")) nueva = "OK_REGANDO";
                        else if (r.startsWith("OK")) nueva = "OK_IDLE";
                        else nueva = "FUGA";
                        if (!nueva.equals(saludEngine)) {
                            if ("FUGA".equals(nueva)) log(ROJO + NEGRITA + "El engine responde KO: FUGA detectada -> aviso a Central");
                            else if ("FUGA".equals(saludEngine) || "ENGINE_KO".equals(saludEngine)) log(VERDE + "Engine OK");
                            saludEngine = nueva;
                        }
                        Thread.sleep(1000);
                    }
                } catch (IOException e) {
                    saludEngine = "ENGINE_KO";
                    log(ROJO + NEGRITA + "ALERTA: el engine no responde (" + e.getMessage()
                            + "). Estacion AVERIADA -> aviso a Central. Esperando reconexion...");
                }
            }
        } catch (IOException e) {
            log(ROJO + "Error en el puerto " + puerto + " del engine: " + e.getMessage());
            System.exit(3);
        } catch (InterruptedException ignored) { }
    }

    // ------------------------------------------------------------------ utilidades

    private static void imprimirEstado() {
        System.out.println(NEGRITA + "Estado " + idWS + RST + ": registro=" + (credencial != null ? "SI (credencial guardada)" : "NO")
                + " | central=" + estadoCentral + " | clave=" + (clave != null ? Seguridad.huella(clave) : "SIN CLAVE")
                + " | engine=" + describir(saludEngine));
    }

    private static String describir(String salud) {
        switch (salud) {
            case "OK_IDLE":   // bloqueada: el engine esta bien, pero la WS no esta disponible
                if ("BLOQUEADA".equals(estadoCentral)) return AMARILLO + "ENGINE OK (estacion bloqueada por Central)" + RST;
                if ("ALERTA_CLIMA".equals(estadoCentral)) return AMARILLO + "ENGINE OK (fuera de servicio por alerta climatica)" + RST;
                return VERDE + "DISPONIBLE (engine OK)" + RST;
            case "OK_REGANDO": return VERDE + "REGANDO" + RST;
            case "FUGA": return ROJO + "FUGA" + RST;
            default: return ROJO + "AVERIADA (engine sin respuesta)" + RST;
        }
    }

    private static String campo(String s, int i) {
        String[] c = s.split("#", -1);
        return c.length > i ? c[i] : "";
    }

    static void hilo(String nombre, Runnable r) {
        Thread t = new Thread(r, nombre);
        t.setDaemon(true);
        t.start();
    }

    static void dormir(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
    }

    static synchronized void log(String msg) {
        System.out.println(GRIS + LocalTime.now().format(DateTimeFormatter.ofPattern("HH:mm:ss")) + RST
                + " [MONITOR " + idWS + "] " + msg + RST);
    }
}
