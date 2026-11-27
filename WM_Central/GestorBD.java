import java.io.File;
import java.sql.*;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Acceso a la base de datos SQLite de WM_Central.
 * Una unica conexion compartida y todos los metodos synchronized: SQLite solo admite
 * un escritor a la vez, asi evitamos el error "database is locked".
 *
 * Tablas: estaciones, operarios, riegos, claves (clave simetrica de cada WS) y auditoria (Release 2).
 * Las credenciales de las WS NO estan aqui: son de WM_Registry (su propia BD).
 */
public class GestorBD {
    private final Connection conn;

    public GestorBD(String ruta) throws SQLException {
        File f = new File(ruta).getAbsoluteFile();
        if (f.getParentFile() != null) f.getParentFile().mkdirs();
        conn = DriverManager.getConnection("jdbc:sqlite:" + f.getPath());

        try (Statement st = conn.createStatement()) {
            st.execute("PRAGMA busy_timeout = 5000");
            st.execute("CREATE TABLE IF NOT EXISTS estaciones (" +
                    "id TEXT PRIMARY KEY, ubicacion TEXT NOT NULL, estado TEXT NOT NULL DEFAULT 'DISCONNECTED')");
            try { st.execute("ALTER TABLE estaciones ADD COLUMN bloqueada INTEGER NOT NULL DEFAULT 0"); }
            catch (SQLException yaExiste) { /* columna ya creada en un arranque anterior */ }

            st.execute("CREATE TABLE IF NOT EXISTS operarios (id TEXT PRIMARY KEY, nombre TEXT NOT NULL)");
            st.execute("CREATE TABLE IF NOT EXISTS riegos (" +
                    "id_riego TEXT PRIMARY KEY, id_estacion TEXT NOT NULL, operario TEXT, " +
                    "segundos INTEGER, litros REAL, motivo TEXT, fecha TIMESTAMP DEFAULT CURRENT_TIMESTAMP)");
            // Release 2: clave de cifrado simetrico UNICA por WS (la entrega la Central al autenticarse el monitor)
            st.execute("CREATE TABLE IF NOT EXISTS claves (" +
                    "id_estacion TEXT PRIMARY KEY, clave TEXT NOT NULL, fecha TEXT NOT NULL)");
            // Release 2: registro de auditoria estructurado
            st.execute("CREATE TABLE IF NOT EXISTS auditoria (" +
                    "id INTEGER PRIMARY KEY AUTOINCREMENT, fecha TEXT NOT NULL, nivel TEXT NOT NULL, evento TEXT NOT NULL, " +
                    "actor TEXT, origen TEXT, descripcion TEXT)");

            // Operarios iniciales (solo se insertan la primera vez). Las WS ya NO se crean aqui:
            // en la Release 2 se dan de alta a traves de WM_Registry.
            st.execute("INSERT OR IGNORE INTO operarios (id, nombre) VALUES " +
                    "('FO-01','Operario 1'),('FO-02','Operario 2'),('FO-03','Operario 3')," +
                    "('FO-04','Operario 4'),('FO-05','Operario 5')");

            // Al (re)arrancar no conocemos el estado real de ninguna WS hasta que su monitor conecte
            st.execute("UPDATE estaciones SET estado = 'DISCONNECTED'");
        }
    }

    /** Devuelve [id, ubicacion, bloqueada(0/1), litrosTotales] de cada WS conocida. */
    public synchronized List<String[]> cargarEstaciones() throws SQLException {
        List<String[]> lista = new ArrayList<>();
        String sql = "SELECT e.id, e.ubicacion, e.bloqueada, " +
                "COALESCE((SELECT SUM(litros) FROM riegos r WHERE r.id_estacion = e.id), 0) AS total " +
                "FROM estaciones e ORDER BY e.id";
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) {
                lista.add(new String[]{rs.getString(1), rs.getString(2),
                        String.valueOf(rs.getInt(3)), String.valueOf(rs.getDouble(4))});
            }
        }
        return lista;
    }

    public synchronized double litrosTotales(String id) {
        try (PreparedStatement ps = conn.prepareStatement("SELECT COALESCE(SUM(litros), 0) FROM riegos WHERE id_estacion = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) { return rs.next() ? rs.getDouble(1) : 0; }
        } catch (SQLException e) {
            return 0;
        }
    }

    public synchronized void registrarEstacion(String id, String ubicacion) {
        ejecutar("INSERT INTO estaciones (id, ubicacion) VALUES (?, ?) " +
                "ON CONFLICT(id) DO UPDATE SET ubicacion = excluded.ubicacion", id, ubicacion);
    }

    /** Baja en WM_Registry: se borra la WS y su clave (el historial de riegos se conserva). */
    public synchronized void borrarEstacion(String id) {
        ejecutar("DELETE FROM estaciones WHERE id = ?", id);
        ejecutar("DELETE FROM claves WHERE id_estacion = ?", id);
    }

    public synchronized void actualizarEstado(String id, String estado) {
        ejecutar("UPDATE estaciones SET estado = ? WHERE id = ?", estado, id);
    }

    public synchronized void setBloqueada(String id, boolean bloqueada) {
        ejecutar("UPDATE estaciones SET bloqueada = ? WHERE id = ?", bloqueada ? "1" : "0", id);
    }

    // ------------------------------------------------------------------ claves simetricas

    /** id WS -> [clave Base64, fecha de emision]. */
    public synchronized Map<String, String[]> cargarClaves() {
        Map<String, String[]> m = new HashMap<>();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT id_estacion, clave, fecha FROM claves")) {
            while (rs.next()) m.put(rs.getString(1), new String[]{rs.getString(2), rs.getString(3)});
        } catch (SQLException e) {
            System.err.println("[SQLITE] Error leyendo claves: " + e.getMessage());
        }
        return m;
    }

    public synchronized void guardarClave(String id, String clave, String fecha) {
        ejecutar("INSERT INTO claves (id_estacion, clave, fecha) VALUES (?, ?, ?) " +
                "ON CONFLICT(id_estacion) DO UPDATE SET clave = excluded.clave, fecha = excluded.fecha", id, clave, fecha);
    }

    public synchronized void borrarClave(String id) {
        ejecutar("DELETE FROM claves WHERE id_estacion = ?", id);
    }

    // ------------------------------------------------------------------ operarios

    public synchronized boolean existeOperario(String id) {
        try (PreparedStatement ps = conn.prepareStatement("SELECT 1 FROM operarios WHERE id = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) { return rs.next(); }
        } catch (SQLException e) {
            System.err.println("[SQLITE] Error consultando operario: " + e.getMessage());
            return false;
        }
    }

    public synchronized void altaOperario(String id, String nombre) {
        ejecutar("INSERT INTO operarios (id, nombre) VALUES (?, ?) " +
                "ON CONFLICT(id) DO UPDATE SET nombre = excluded.nombre", id, nombre);
    }

    /** id operario -> nombre, de todos los operarios registrados. */
    public synchronized Map<String, String> operarios() {
        Map<String, String> m = new java.util.TreeMap<>();
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SELECT id, nombre FROM operarios")) {
            while (rs.next()) m.put(rs.getString(1), rs.getString(2));
        } catch (SQLException e) {
            System.err.println("[SQLITE] Error leyendo operarios: " + e.getMessage());
        }
        return m;
    }

    // ------------------------------------------------------------------ riegos

    /** Guarda un riego finalizado. Devuelve false si ya estaba guardado (mensaje duplicado). */
    public synchronized boolean guardarRiego(String idRiego, String ws, String operario,
                                             int segundos, double litros, String motivo) {
        // La fecha se pone desde Java (hora local, igual que los logs): CURRENT_TIMESTAMP de SQLite va en UTC
        String sql = "INSERT OR IGNORE INTO riegos (id_riego, id_estacion, operario, segundos, litros, motivo, fecha) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?)";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(7, java.time.LocalDateTime.now().format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
            ps.setString(1, idRiego);
            ps.setString(2, ws);
            ps.setString(3, operario);
            ps.setInt(4, segundos);
            ps.setDouble(5, litros);
            ps.setString(6, motivo);
            return ps.executeUpdate() > 0;
        } catch (SQLException e) {
            System.err.println("[SQLITE] Error guardando riego: " + e.getMessage());
            return false;
        }
    }

    /** Ultimos n riegos: [fecha, ws, operario, segundos, litros, motivo]. */
    public synchronized List<String[]> ultimosRiegos(int n) {
        List<String[]> lista = new ArrayList<>();
        String sql = "SELECT fecha, id_estacion, operario, segundos, litros, motivo FROM riegos " +
                "ORDER BY fecha DESC LIMIT ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, n);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    lista.add(new String[]{rs.getString(1), rs.getString(2), rs.getString(3),
                            String.valueOf(rs.getInt(4)), String.format(java.util.Locale.ROOT, "%.2f", rs.getDouble(5)),
                            rs.getString(6)});
                }
            }
        } catch (SQLException e) {
            System.err.println("[SQLITE] Error leyendo riegos: " + e.getMessage());
        }
        return lista;
    }

    // ------------------------------------------------------------------ auditoria

    public synchronized void auditar(String fecha, String nivel, String evento, String actor, String origen, String descripcion) {
        ejecutar("INSERT INTO auditoria (fecha, nivel, evento, actor, origen, descripcion) VALUES (?, ?, ?, ?, ?, ?)",
                fecha, nivel, evento, actor, origen, descripcion);
    }

    /**
     * Ultimos eventos de auditoria (mas recientes primero): [id, fecha, nivel, evento, actor, origen, descripcion].
     * nivel / actor / evento = null -> sin filtro. nivel admite varios separados por comas (p.ej. "ERROR,AVISO").
     */
    public synchronized List<String[]> auditoria(int limite, String nivel, String actor, String evento) {
        List<String[]> lista = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT id, fecha, nivel, evento, actor, origen, descripcion FROM auditoria WHERE 1=1");
        List<String> params = new ArrayList<>();
        if (nivel != null && !nivel.isBlank()) {
            String[] niveles = nivel.split(",");
            sql.append(" AND nivel IN (").append("?,".repeat(niveles.length - 1)).append("?)");
            for (String n : niveles) params.add(n.trim().toUpperCase());
        }
        if (actor != null && !actor.isBlank()) { sql.append(" AND actor = ?"); params.add(actor.trim()); }
        if (evento != null && !evento.isBlank()) { sql.append(" AND evento = ?"); params.add(evento.trim().toUpperCase()); }
        sql.append(" ORDER BY id DESC LIMIT ?");
        try (PreparedStatement ps = conn.prepareStatement(sql.toString())) {
            int k = 1;
            for (String p : params) ps.setString(k++, p);
            ps.setInt(k, limite);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    lista.add(new String[]{String.valueOf(rs.getLong(1)), rs.getString(2), rs.getString(3), rs.getString(4),
                            rs.getString(5), rs.getString(6), rs.getString(7)});
                }
            }
        } catch (SQLException e) {
            System.err.println("[SQLITE] Error leyendo auditoria: " + e.getMessage());
        }
        return lista;
    }

    private void ejecutar(String sql, String... params) {
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) ps.setString(i + 1, params[i]);
            ps.executeUpdate();
        } catch (SQLException e) {
            System.err.println("[SQLITE] Error: " + e.getMessage());
        }
    }
}
