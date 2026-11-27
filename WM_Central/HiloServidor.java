import java.io.IOException;
import java.net.Socket;
import java.net.SocketTimeoutException;

import javax.net.ssl.SSLException;

/**
 * Hilo que atiende a UN monitor (WM_WS_M) conectado por socket TLS (Release 2).
 * Mensajes que entiende (dentro de tramas <STX>DATA<ETX><LRC>, y todo ello dentro del canal TLS):
 *   AUTH#idWS#credencial#ipWS  -> autenticacion con la credencial que dio WM_Registry.
 *                                 Respuesta: OK#ACTIVA|BLOQUEADA|ALERTA_CLIMA#claveAES  o  KO#motivo
 *   HEALTH#idWS#cifrado        -> latido cada segundo; la salud del engine va cifrada con la clave AES de la WS
 *                                 Respuesta: OK#ACTIVA|BLOQUEADA|ALERTA_CLIMA  o  KO#CLAVE_REVOCADA / KO#CLAVE_NO_VALIDA
 *   REGISTER#...               -> ya no se admite: el alta se hace en WM_Registry (API REST HTTPS)
 * Si no llega ningun mensaje en 5 s se considera que el monitor ha caido -> DISCONNECTED.
 * Tras un KO de autenticacion o de clave se cierra la conexion.
 */
public class HiloServidor extends Thread {
    private static final int TIMEOUT_LATIDO_MS = 5000;

    private final Socket socket;
    private String idWS = null;

    public HiloServidor(Socket socket) {
        this.socket = socket;
        setDaemon(true);
        setName("monitor-" + socket.getRemoteSocketAddress());
    }

    public void cerrar() {
        try { socket.close(); } catch (IOException ignored) { }
    }

    @Override
    public void run() {
        String origen = socket.getInetAddress().getHostAddress();
        try {
            socket.setSoTimeout(TIMEOUT_LATIDO_MS);
            Protocolo p = new Protocolo(socket.getInputStream(), socket.getOutputStream());

            while (true) {
                String msg = p.recibir();
                String[] c = msg.split("#", -1);
                String op = c[0].toUpperCase();

                switch (op) {
                    case "REGISTER":
                        p.enviar("KO#El alta de las WS se realiza en WM_Registry (API REST HTTPS)");
                        break;
                    case "AUTH": {
                        String id = c.length > 1 ? c[1].trim() : "";
                        String credencial = c.length > 2 ? c[2].trim() : "";
                        String ipWS = c.length > 3 ? c[3].trim() : "";
                        // Detras del TCP Proxy de Railway la IP del socket es la del proxy: se guardan las dos
                        String desde = ipWS.isEmpty() || ipWS.equals(origen) ? origen : ipWS + " (via " + origen + ")";
                        String resp = WM_Central.autenticar(id, credencial, this, desde);
                        p.enviar(resp);
                        if (!resp.startsWith("OK")) return;   // denegada: se cierra la conexion
                        idWS = id;
                        break;
                    }
                    case "HEALTH": {
                        if (idWS == null) { p.enviar("KO#Monitor no autenticado"); return; }
                        String resp = WM_Central.latido(idWS, this, c.length >= 3 ? c[2].trim() : "");
                        p.enviar(resp);
                        if (resp.startsWith("KO")) return;   // clave revocada / no valida: debe re-autenticarse
                        break;
                    }
                    default:
                        p.enviar("KO#Operacion desconocida: " + op);
                }
            }
        } catch (SSLException e) {
            // Cliente sin TLS (p.ej. un monitor de la Release 1) o certificado no aceptado
            WM_Central.auditar(Auditoria.AVISO, "TLS_KO", idWS == null ? "desconocido" : idWS, origen,
                    "Conexion rechazada: fallo en el canal TLS (" + e.getMessage() + ")");
        } catch (SocketTimeoutException e) {
            if (idWS != null) WM_Central.log("[SOCKET] " + idWS + ": sin latidos del monitor en "
                    + (TIMEOUT_LATIDO_MS / 1000) + " s");
        } catch (IOException e) {
            if (idWS != null) WM_Central.log("[SOCKET] " + idWS + ": conexion con monitor perdida (" + e.getMessage() + ")");
        } finally {
            cerrar();
            if (idWS != null) WM_Central.monitorDesconectado(idWS, this);
        }
    }
}
