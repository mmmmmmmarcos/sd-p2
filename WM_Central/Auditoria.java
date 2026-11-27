import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/**
 * Registro de auditoria de WM_Central (Release 2).
 *
 * Cada evento es un registro estructurado con:
 *   fecha   -> fecha y hora del evento
 *   nivel   -> INFO | AVISO | ERROR
 *   evento  -> que accion se realiza (AUTH_OK, AUTH_KO, CLAVE_REVOCADA, FUGA, ESTADO_WS, BLOQUEO, ALERTA_CLIMA...)
 *   actor   -> quien la produce (WS-01, FO-02, WM_W, FRONT, WM_Central...)
 *   origen  -> desde donde (IP de la WS, IP del operario FO, IP del navegador...)
 *   descripcion -> parametros / descripcion del evento
 *
 * Se guarda en dos sitios:
 *   - tabla "auditoria" de SQLite (la consulta API_Central: GET /api/auditoria)
 *   - fichero auditoria.log (una linea JSON por evento, junto a la BD) para poder procesarlo con otras herramientas
 */
public final class Auditoria {
    private Auditoria() { }

    public static final String INFO = "INFO", AVISO = "AVISO", ERROR = "ERROR";
    private static final DateTimeFormatter FECHA = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static File fichero;

    static void configurar(String rutaBD) {
        File bd = new File(rutaBD).getAbsoluteFile();
        fichero = new File(bd.getParentFile(), "auditoria.log");
    }

    static void registrar(String nivel, String evento, String actor, String origen, String descripcion) {
        String fecha = LocalDateTime.now().format(FECHA);
        actor = actor == null || actor.isBlank() ? "-" : actor;
        origen = origen == null || origen.isBlank() ? "-" : origen;
        if (WM_Central.bd != null) WM_Central.bd.auditar(fecha, nivel, evento, actor, origen, descripcion);
        if (fichero != null) {
            String linea = Json.texto(Json.mapa("fecha", fecha, "nivel", nivel, "evento", evento,
                    "actor", actor, "origen", origen, "descripcion", descripcion)) + "\n";
            synchronized (Auditoria.class) {
                try {
                    Files.writeString(fichero.toPath(), linea, StandardCharsets.UTF_8,
                            StandardOpenOption.CREATE, StandardOpenOption.APPEND);
                } catch (IOException e) {
                    System.err.println("[AUDITORIA] No se pudo escribir " + fichero + ": " + e.getMessage());
                }
            }
        }
    }
}
