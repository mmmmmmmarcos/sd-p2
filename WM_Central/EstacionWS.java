/**
 * Estado en memoria de una Watering Station tal y como la ve WM_Central.
 * Todos los accesos se hacen con el lock de WM_Central (WM_Central.LOCK).
 *
 * Release 2: ademas del estado de riego guarda el registro (WM_Registry), la autenticacion del monitor,
 * la clave de cifrado simetrico (token) de la WS y el clima / alerta climatica que comunica WM_W.
 */
public class EstacionWS {
    public static final String AVAILABLE = "AVAILABLE";
    public static final String WATERING = "WATERING";
    public static final String LEAK = "LEAK";
    public static final String OUT_OF_SERVICE = "OUT_OF_SERVICE";
    public static final String DISCONNECTED = "DISCONNECTED";

    /** Salud que reporta el monitor cada segundo. */
    public static final String SALUD_OK_IDLE = "OK_IDLE";
    public static final String SALUD_OK_REGANDO = "OK_REGANDO";
    public static final String SALUD_FUGA = "FUGA";
    public static final String SALUD_ENGINE_KO = "ENGINE_KO";

    static boolean saludValida(String s) {
        return SALUD_OK_IDLE.equals(s) || SALUD_OK_REGANDO.equals(s) || SALUD_FUGA.equals(s) || SALUD_ENGINE_KO.equals(s);
    }

    final String id;
    String ubicacion;
    String estado = DISCONNECTED;
    boolean bloqueada;
    double litrosTotales;

    // Registro y seguridad (Release 2)
    String fechaAlta = "";         // fecha de alta en WM_Registry ("" = aun no confirmada por el Registry)
    String clave;                  // clave AES-256 (Base64) UNICA de esta WS; null = sin clave vigente
    String fechaClave = "";        // cuando se emitio la clave
    boolean claveRevocada;         // la Central revoco la clave: fuera de servicio hasta que el monitor se re-autentique
    String ipMonitor = "";         // desde donde se autentico el monitor
    long ultimoAvisoCifrado;       // para no repetir en la auditoria el mismo error de cifrado cada segundo

    // Conexion del monitor
    HiloServidor monitor;          // hilo del monitor autenticado (null = desconectada)
    String salud = SALUD_ENGINE_KO;
    long ultimoLatido;             // ultimo AUTH/HEALTH recibido del monitor (para detectar monitores duplicados)

    // Riego en curso
    String idRiego = "";
    String operario = "";
    int segundos;
    int objetivo;
    double caudal;
    double volumen;
    long pendienteDesde;           // >0 mientras esperamos que la WS confirme el inicio
    long ultimaActividad;          // ultimo INICIO/TEL recibido del riego en curso

    // Clima (WM_W)
    boolean alertaClima;
    String motivoClima = "";
    String alertaDesde = "";
    String ciudad = "";
    String descClima = "";
    Double temperatura;
    long climaRecibido;            // ms del ultimo informe de clima (0 = nunca)
    String errorClima = "";        // error de WM_W al consultar OpenWeather ("" = sin error)

    EstacionWS(String id, String ubicacion) {
        this.id = id;
        this.ubicacion = ubicacion;
    }

    boolean tieneRiego() {
        return !idRiego.isEmpty();
    }

    void limpiarRiego() {
        idRiego = "";
        operario = "";
        segundos = 0;
        objetivo = 0;
        caudal = 0;
        volumen = 0;
        pendienteDesde = 0;
        ultimaActividad = 0;
    }

    /**
     * Tabla de estados (el monitor es quien informa de la salud):
     *   Claves revocadas por la Central      -> OUT_OF_SERVICE (naranja) hasta que el monitor se re-autentique
     *   Monitor caido                        -> DISCONNECTED (gris)
     *   Monitor OK + Engine KO / fuga        -> LEAK (rojo)
     *   Bloqueada por Central                -> OUT_OF_SERVICE (naranja)
     *   Regando o riego recien autorizado    -> WATERING (verde parpadeante). Con alerta climatica el riego
     *                                           en curso termina con normalidad...
     *   Alerta climatica (WM_W)              -> ...y despues OUT_OF_SERVICE
     *   Resto                                -> AVAILABLE (verde)
     */
    String calcularEstado() {
        if (claveRevocada) return OUT_OF_SERVICE;
        // salud "" = monitor recien autenticado que aun no ha enviado su primer HEALTH: no es una fuga
        if (monitor == null || salud.isEmpty()) return DISCONNECTED;
        if (SALUD_FUGA.equals(salud) || SALUD_ENGINE_KO.equals(salud)) return LEAK;
        if (bloqueada) return OUT_OF_SERVICE;
        // Ocupada mientras haya un riego autorizado o en curso (aunque el monitor aun no lo haya reportado)
        if (SALUD_OK_REGANDO.equals(salud) || pendienteDesde > 0 || tieneRiego()) return WATERING;
        if (alertaClima) return OUT_OF_SERVICE;
        return AVAILABLE;
    }

    /** Situacion que se comunica al monitor en cada respuesta: ACTIVA | BLOQUEADA | ALERTA_CLIMA. */
    String estadoParaMonitor() {
        if (bloqueada) return "BLOQUEADA";
        if (alertaClima) return "ALERTA_CLIMA";
        return "ACTIVA";
    }

    String detalle() {
        switch (estado) {
            case WATERING:
                String aviso = alertaClima ? " | ALERTA CLIMA: fuera de servicio al terminar" : "";
                if (pendienteDesde > 0 && segundos == 0) return "Autorizado, abriendo valvula... (Op: " + operario + ")" + aviso;
                return String.format(java.util.Locale.ROOT, "%.1f L/min | %.2f L | %d/%s s | Op: %s",
                        caudal, volumen, segundos, objetivo == 0 ? "sin limite" : String.valueOf(objetivo), operario) + aviso;
            case LEAK:
                return SALUD_ENGINE_KO.equals(salud) ? "AVERIADA: engine sin respuesta" : "FUGA detectada";
            case OUT_OF_SERVICE:
                if (claveRevocada) return "Claves REVOCADAS: el monitor debe re-autenticarse";
                if (bloqueada) return "Out of Service (bloqueada por Central)";
                if (alertaClima) return "Alerta climatica: " + motivoClima;
                return "Out of Service";
            case DISCONNECTED:
                if (monitor != null) return "Monitor conectado, esperando estado del engine...";
                return fechaAlta.isEmpty() ? "Desconectada" : "Desconectada (registrada, sin autenticar)";
            default:
                return "Disponible";
        }
    }
}
