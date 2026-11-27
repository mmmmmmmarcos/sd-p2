import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import javax.net.ssl.SSLContext;

/**
 * Cliente REST (HTTPS) de WM_Central hacia WM_Registry.
 *  - verificar(): POST /api/autenticacion -> comprueba la credencial que presenta un monitor en su AUTH.
 *  - listar():    GET  /api/registro      -> WS dadas de alta (la Central sincroniza su lista cada 3 s).
 * WM_Registry es quien guarda las credenciales (solo su hash): la Central nunca las almacena.
 */
public final class ClienteRegistry {
    private ClienteRegistry() { }

    static String url;
    private static SSLContext tls;

    static void configurar(String urlRegistry) throws Exception {
        url = urlRegistry.replaceAll("/+$", "");
        tls = Seguridad.contextoCliente();
    }

    /** Respuesta de WM_Registry: {"valida":true|false, "motivo":..., "ubicacion":..., "fechaAlta":...}. */
    static Map<String, Object> verificar(String id, String credencial) {
        try {
            String[] r = Seguridad.http(tls, "POST", url + "/api/autenticacion",
                    Json.texto(Json.mapa("id", id, "credencial", credencial)));
            Map<String, Object> m = Json.objeto(r[1]);
            if (!"200".equals(r[0])) m.put("valida", false);
            return m;
        } catch (IOException | RuntimeException e) {
            return Json.mapa("valida", false, "motivo", "WM_Registry no disponible (" + e.getMessage() + ")", "sinRegistry", true);
        }
    }

    /** Lista de WS registradas: cada una {"id", "ubicacion", "fechaAlta"}. Lanza IOException si el Registry no responde. */
    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> listar() throws IOException {
        String[] r = Seguridad.http(tls, "GET", url + "/api/registro", null);
        if (!"200".equals(r[0])) throw new IOException("WM_Registry respondio " + r[0]);
        List<Map<String, Object>> lista = new ArrayList<>();
        for (Object o : Json.lista(r[1])) if (o instanceof Map) lista.add((Map<String, Object>) o);
        return lista;
    }
}
