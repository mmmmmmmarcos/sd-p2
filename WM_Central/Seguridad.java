import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.DatagramSocket;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;

import javax.crypto.Cipher;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.PBEKeySpec;
import javax.crypto.spec.SecretKeySpec;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/**
 * Utilidades de seguridad de la Release 2 (solo JDK, sin librerias externas).
 *
 *  1. Cifrado simetrico de los mensajes entre WM_Central y cada WS: AES-256-GCM con una clave UNICA por WS.
 *     - GCM es cifrado autenticado: ademas de ocultar el contenido, la etiqueta de 128 bits detecta cualquier
 *       modificacion del mensaje (un MITM no puede ni leer ni alterar las ordenes sin la clave).
 *     - IV aleatorio de 96 bits por mensaje (nunca se repite con la misma clave).
 *     - El ID de la WS se pasa como AAD: un mensaje cifrado para WS-01 no se puede hacer pasar por uno de WS-02.
 *     - Formato en Kafka (sobre):  CIF#idWS#base64(IV | texto cifrado | etiqueta)
 *  2. Credenciales de WM_Registry: aleatorias (192 bits) y guardadas solo como hash PBKDF2-HMAC-SHA256 con sal.
 *  3. TLS: contextos SSL para el canal seguro WS <-> WM_Registry (HTTPS) y WS <-> WM_Central (sockets).
 *     El certificado es autofirmado (carpeta certs/) y los clientes solo confian en el (certificate pinning).
 *
 * (Este fichero es identico en WM_Central, WM_Registry y WM_WS.)
 */
public final class Seguridad {
    private Seguridad() { }

    public static final String PREFIJO_SOBRE = "CIF";
    private static final SecureRandom RND = new SecureRandom();
    private static final int IV_BYTES = 12;
    private static final int TAG_BITS = 128;
    private static final int PBKDF2_ITERACIONES = 20_000;

    // ------------------------------------------------------------------ AES-256-GCM

    /** Clave AES de 256 bits nueva, en Base64. */
    public static String nuevaClaveAES() {
        byte[] k = new byte[32];
        RND.nextBytes(k);
        return b64(k);
    }

    /** Cifra texto con la clave (Base64). contexto = datos asociados autenticados (AAD), p.ej. el ID de la WS. */
    public static String cifrar(String claveB64, String texto, String contexto) throws GeneralSecurityException {
        byte[] iv = new byte[IV_BYTES];
        RND.nextBytes(iv);
        Cipher c = Cipher.getInstance("AES/GCM/NoPadding");
        c.init(Cipher.ENCRYPT_MODE, claveAES(claveB64), new GCMParameterSpec(TAG_BITS, iv));
        c.updateAAD(contexto.getBytes(StandardCharsets.UTF_8));
        byte[] cifrado = c.doFinal(texto.getBytes(StandardCharsets.UTF_8));
        byte[] todo = new byte[iv.length + cifrado.length];
        System.arraycopy(iv, 0, todo, 0, iv.length);
        System.arraycopy(cifrado, 0, todo, iv.length, cifrado.length);
        return b64(todo);
    }

    /** Descifra y verifica. Lanza GeneralSecurityException si la clave no es la correcta o el mensaje se ha alterado. */
    public static String descifrar(String claveB64, String datosB64, String contexto) throws GeneralSecurityException {
        byte[] todo;
        try { todo = Base64.getDecoder().decode(datosB64.trim()); }
        catch (IllegalArgumentException e) { throw new GeneralSecurityException("Base64 no valido"); }
        if (todo.length < IV_BYTES + TAG_BITS / 8) throw new GeneralSecurityException("mensaje cifrado demasiado corto");
        Cipher c = Cipher.getInstance("AES/GCM/NoPadding");
        c.init(Cipher.DECRYPT_MODE, claveAES(claveB64), new GCMParameterSpec(TAG_BITS, todo, 0, IV_BYTES));
        c.updateAAD(contexto.getBytes(StandardCharsets.UTF_8));
        return new String(c.doFinal(todo, IV_BYTES, todo.length - IV_BYTES), StandardCharsets.UTF_8);
    }

    private static SecretKeySpec claveAES(String b64) throws GeneralSecurityException {
        byte[] k;
        try { k = Base64.getDecoder().decode(b64 == null ? "" : b64); }
        catch (IllegalArgumentException e) { throw new GeneralSecurityException("clave no valida"); }
        if (k.length != 32) throw new GeneralSecurityException("la clave AES debe ser de 256 bits");
        return new SecretKeySpec(k, "AES");
    }

    /** Sobre para Kafka: CIF#idWS#cifrado. El ID va en claro para saber con que clave descifrar. */
    public static String sobre(String idWS, String claveB64, String texto) throws GeneralSecurityException {
        return PREFIJO_SOBRE + "#" + idWS + "#" + cifrar(claveB64, texto, idWS);
    }

    public static boolean esSobre(String msg) {
        return msg != null && msg.startsWith(PREFIJO_SOBRE + "#");
    }

    /** [idWS, cifrado] de un sobre, o null si el mensaje no es un sobre bien formado. */
    public static String[] partesSobre(String msg) {
        if (!esSobre(msg)) return null;
        String[] c = msg.split("#", 3);
        return c.length == 3 && !c[1].isEmpty() && !c[2].isEmpty() ? new String[]{c[1], c[2]} : null;
    }

    public static String abrirSobre(String claveB64, String[] partes) throws GeneralSecurityException {
        return descifrar(claveB64, partes[1], partes[0]);
    }

    /** Huella corta de una clave para mostrarla (panel, logs) SIN revelar la clave. */
    public static String huella(String claveB64) {
        if (claveB64 == null || claveB64.isEmpty()) return "";
        try {
            byte[] h = MessageDigest.getInstance("SHA-256").digest(claveB64.getBytes(StandardCharsets.UTF_8));
            return String.format("%02x%02x-%02x%02x", h[0], h[1], h[2], h[3]);
        } catch (GeneralSecurityException e) {
            return "?";
        }
    }

    // ------------------------------------------------------------------ credenciales (WM_Registry)

    public static String nuevaCredencial() {
        byte[] b = new byte[24];
        RND.nextBytes(b);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(b);
    }

    public static String nuevaSal() {
        byte[] b = new byte[16];
        RND.nextBytes(b);
        return b64(b);
    }

    public static String hashCredencial(String credencial, String salB64) {
        try {
            PBEKeySpec spec = new PBEKeySpec(credencial.toCharArray(), Base64.getDecoder().decode(salB64), PBKDF2_ITERACIONES, 256);
            return b64(SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256").generateSecret(spec).getEncoded());
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("PBKDF2 no disponible", e);
        }
    }

    public static boolean credencialValida(String credencial, String salB64, String hashB64) {
        if (credencial == null || credencial.isEmpty() || salB64 == null || hashB64 == null) return false;
        return iguales(hashCredencial(credencial, salB64), hashB64);
    }

    /** Comparacion en tiempo constante (no da pistas por el tiempo de respuesta). */
    public static boolean iguales(String a, String b) {
        if (a == null || b == null) return false;
        return MessageDigest.isEqual(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
    }

    // ------------------------------------------------------------------ TLS

    public static String rutaKeystore() { return env("WM_KEYSTORE", "certs/servidor.p12"); }
    public static String rutaTruststore() { return env("WM_TRUSTSTORE", "certs/confianza.p12"); }
    public static String passAlmacenes() { return env("WM_KEYSTORE_PASS", "wmsd2627"); }

    /** Contexto TLS de servidor con el certificado (y su clave privada) del keystore PKCS12. */
    public static SSLContext contextoServidor() throws GeneralSecurityException, IOException {
        String pass = passAlmacenes();
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(cargarAlmacen(rutaKeystore(), pass), pass.toCharArray());
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(kmf.getKeyManagers(), null, RND);
        return ctx;
    }

    /** Contexto TLS de cliente que SOLO confia en el certificado de la practica (truststore). */
    public static SSLContext contextoCliente() throws GeneralSecurityException, IOException {
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(cargarAlmacen(rutaTruststore(), passAlmacenes()));
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(null, tmf.getTrustManagers(), RND);
        return ctx;
    }

    private static KeyStore cargarAlmacen(String ruta, String pass) throws GeneralSecurityException, IOException {
        File f = localizar(ruta);
        if (f == null) throw new IOException("no se encuentra " + ruta + " (ejecuta desde la raiz del proyecto o define WM_KEYSTORE/WM_TRUSTSTORE)");
        KeyStore ks = KeyStore.getInstance("PKCS12");
        try (InputStream in = new FileInputStream(f)) { ks.load(in, pass.toCharArray()); }
        return ks;
    }

    public static File localizar(String ruta) {
        for (String r : new String[]{ruta, "../" + ruta, "/app/" + ruta}) {
            File f = new File(r);
            if (f.isFile()) return f;
        }
        return null;
    }

    // ------------------------------------------------------------------ cliente HTTP(S) para las APIs REST

    /**
     * Peticion HTTP(S). Devuelve {codigo, cuerpo}. Con ctx != null y URL https se usa el truststore de la practica.
     * cabeceras = nombre1, valor1, nombre2, valor2...
     */
    public static String[] http(SSLContext ctx, String metodo, String url, String cuerpoJson, String... cabeceras) throws IOException {
        HttpURLConnection con = (HttpURLConnection) URI.create(url).toURL().openConnection();
        if (con instanceof HttpsURLConnection && ctx != null) {
            HttpsURLConnection https = (HttpsURLConnection) con;
            https.setSSLSocketFactory(ctx.getSocketFactory());
            // El truststore solo contiene el certificado autofirmado de la practica (certificate pinning): un MITM
            // no puede presentarlo sin su clave privada. Por eso no se exige que el nombre del host coincida
            // con el del certificado (cambia entre local, laboratorio y Railway).
            https.setHostnameVerifier((host, sesion) -> true);
        }
        con.setConnectTimeout(4000);
        con.setReadTimeout(8000);
        con.setRequestMethod(metodo);
        con.setRequestProperty("Accept", "application/json");
        for (int k = 0; k + 1 < cabeceras.length; k += 2) {
            if (cabeceras[k + 1] != null) con.setRequestProperty(cabeceras[k], cabeceras[k + 1]);
        }
        if (cuerpoJson != null) {
            byte[] b = cuerpoJson.getBytes(StandardCharsets.UTF_8);
            con.setDoOutput(true);
            con.setRequestProperty("Content-Type", "application/json; charset=UTF-8");
            try (OutputStream os = con.getOutputStream()) { os.write(b); }
        }
        int codigo = con.getResponseCode();
        InputStream in = codigo >= 400 ? con.getErrorStream() : con.getInputStream();
        String resp = "";
        if (in != null) {
            try (InputStream is = in) { resp = new String(is.readAllBytes(), StandardCharsets.UTF_8); }
        }
        return new String[]{String.valueOf(codigo), resp};
    }

    // ------------------------------------------------------------------ utilidades

    public static String env(String nombre, String def) {
        String v = System.getenv(nombre);
        return v == null || v.isBlank() ? def : v.trim();
    }

    /** IP de este equipo para la auditoria (WM_IP permite fijarla, p.ej. la del PC anfitrion de Docker). */
    public static String ipLocal() {
        String fija = System.getenv("WM_IP");
        if (fija != null && !fija.isBlank()) return fija.trim();
        try (DatagramSocket s = new DatagramSocket()) {
            s.connect(InetAddress.getByName("8.8.8.8"), 53);   // no envia nada: solo elige la interfaz de salida
            return s.getLocalAddress().getHostAddress();
        } catch (Exception e) {
            try { return InetAddress.getLocalHost().getHostAddress(); } catch (Exception e2) { return "desconocida"; }
        }
    }

    static String b64(byte[] b) {
        return Base64.getEncoder().encodeToString(b);
    }
}
