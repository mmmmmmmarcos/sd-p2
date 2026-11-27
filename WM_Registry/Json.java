import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * JSON minimo (sin librerias externas) para las APIs REST de la Release 2.
 *
 *   Json.parse(texto)   -> Map&lt;String,Object&gt; / List&lt;Object&gt; / String / Double / Boolean / null
 *   Json.objeto(texto)  -> igual que parse, pero exige un objeto {...}
 *   Json.texto(valor)   -> serializa Map / List / String / Number / Boolean / null
 *   Json.mapa(k1, v1, k2, v2, ...) -> construye un objeto (respeta el orden de las claves)
 *
 * (Este fichero es identico en WM_Central, WM_Registry, WM_WS y WM_W.)
 */
public final class Json {
    private final String s;
    private int i;

    private Json(String s) {
        this.s = s;
    }

    // ------------------------------------------------------------------ lectura

    public static Object parse(String texto) {
        Json p = new Json(texto == null ? "" : texto);
        p.espacios();
        Object v = p.valor();
        p.espacios();
        if (p.i != p.s.length()) throw p.error("texto sobrante");
        return v;
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> objeto(String texto) {
        Object o = parse(texto);
        if (!(o instanceof Map)) throw new IllegalArgumentException("JSON no valido: se esperaba un objeto {...}");
        return (Map<String, Object>) o;
    }

    @SuppressWarnings("unchecked")
    public static List<Object> lista(String texto) {
        Object o = parse(texto);
        if (!(o instanceof List)) throw new IllegalArgumentException("JSON no valido: se esperaba una lista [...]");
        return (List<Object>) o;
    }

    /** Texto de un campo (los numeros enteros se devuelven sin ".0"). def si falta o es null. */
    public static String str(Map<String, Object> m, String clave, String def) {
        Object v = m == null ? null : m.get(clave);
        if (v == null) return def;
        if (v instanceof Double) {
            double d = (Double) v;
            if (d == Math.rint(d) && Math.abs(d) < 1e15) return String.valueOf((long) d);
        }
        return v.toString();
    }

    public static Double num(Map<String, Object> m, String clave) {
        Object v = m == null ? null : m.get(clave);
        if (v instanceof Number) return ((Number) v).doubleValue();
        if (v instanceof String) {
            try { return Double.parseDouble(((String) v).trim()); } catch (NumberFormatException e) { return null; }
        }
        return null;
    }

    public static boolean bool(Map<String, Object> m, String clave) {
        Object v = m == null ? null : m.get(clave);
        return v instanceof Boolean ? (Boolean) v : v != null && "true".equalsIgnoreCase(v.toString());
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> sub(Map<String, Object> m, String clave) {
        Object v = m == null ? null : m.get(clave);
        return v instanceof Map ? (Map<String, Object>) v : null;
    }

    private Object valor() {
        if (i >= s.length()) throw error("fin inesperado");
        char c = s.charAt(i);
        switch (c) {
            case '{': return leerObjeto();
            case '[': return leerLista();
            case '"': return cadena();
            case 't': literal("true"); return Boolean.TRUE;
            case 'f': literal("false"); return Boolean.FALSE;
            case 'n': literal("null"); return null;
            default: return numero();
        }
    }

    private Map<String, Object> leerObjeto() {
        Map<String, Object> m = new LinkedHashMap<>();
        i++;
        espacios();
        if (mira('}')) { i++; return m; }
        while (true) {
            espacios();
            if (!mira('"')) throw error("se esperaba el nombre de un campo");
            String k = cadena();
            espacios();
            esperar(':');
            espacios();
            m.put(k, valor());
            espacios();
            if (mira(',')) { i++; continue; }
            esperar('}');
            return m;
        }
    }

    private List<Object> leerLista() {
        List<Object> l = new ArrayList<>();
        i++;
        espacios();
        if (mira(']')) { i++; return l; }
        while (true) {
            espacios();
            l.add(valor());
            espacios();
            if (mira(',')) { i++; continue; }
            esperar(']');
            return l;
        }
    }

    private String cadena() {
        StringBuilder sb = new StringBuilder();
        i++; // comilla inicial
        while (true) {
            if (i >= s.length()) throw error("cadena sin cerrar");
            char c = s.charAt(i++);
            if (c == '"') return sb.toString();
            if (c != '\\') { sb.append(c); continue; }
            if (i >= s.length()) throw error("escape incompleto");
            char e = s.charAt(i++);
            switch (e) {
                case 'n': sb.append('\n'); break;
                case 't': sb.append('\t'); break;
                case 'r': sb.append('\r'); break;
                case 'b': sb.append('\b'); break;
                case 'f': sb.append('\f'); break;
                case 'u':
                    if (i + 4 > s.length()) throw error("escape \\u incompleto");
                    try { sb.append((char) Integer.parseInt(s.substring(i, i + 4), 16)); }
                    catch (NumberFormatException ex) { throw error("escape \\u no valido"); }
                    i += 4;
                    break;
                default: sb.append(e);   // \"  \\  \/
            }
        }
    }

    private Double numero() {
        int ini = i;
        while (i < s.length() && "+-0123456789.eE".indexOf(s.charAt(i)) >= 0) i++;
        if (ini == i) throw error("valor no valido");
        try { return Double.parseDouble(s.substring(ini, i)); }
        catch (NumberFormatException e) { throw error("numero no valido"); }
    }

    private void literal(String l) {
        if (!s.startsWith(l, i)) throw error("se esperaba " + l);
        i += l.length();
    }

    private boolean mira(char c) {
        return i < s.length() && s.charAt(i) == c;
    }

    private void esperar(char c) {
        if (!mira(c)) throw error("se esperaba '" + c + "'");
        i++;
    }

    private void espacios() {
        while (i < s.length() && Character.isWhitespace(s.charAt(i))) i++;
    }

    private IllegalArgumentException error(String motivo) {
        return new IllegalArgumentException("JSON no valido (posicion " + i + "): " + motivo);
    }

    // ------------------------------------------------------------------ escritura

    public static Map<String, Object> mapa(Object... claveValor) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int k = 0; k + 1 < claveValor.length; k += 2) m.put(String.valueOf(claveValor[k]), claveValor[k + 1]);
        return m;
    }

    public static String texto(Object o) {
        StringBuilder sb = new StringBuilder();
        escribir(sb, o);
        return sb.toString();
    }

    private static void escribir(StringBuilder sb, Object o) {
        if (o == null) {
            sb.append("null");
        } else if (o instanceof String) {
            escribirCadena(sb, (String) o);
        } else if (o instanceof Double || o instanceof Float) {
            double d = ((Number) o).doubleValue();
            if (Double.isNaN(d) || Double.isInfinite(d)) sb.append("null");
            // 2 decimales como mucho y nunca en notacion cientifica
            else sb.append(BigDecimal.valueOf(Math.round(d * 100) / 100.0).stripTrailingZeros().toPlainString());
        } else if (o instanceof Number || o instanceof Boolean) {
            sb.append(o);
        } else if (o instanceof Map) {
            sb.append('{');
            boolean primero = true;
            for (Map.Entry<?, ?> e : ((Map<?, ?>) o).entrySet()) {
                if (!primero) sb.append(',');
                primero = false;
                escribirCadena(sb, String.valueOf(e.getKey()));
                sb.append(':');
                escribir(sb, e.getValue());
            }
            sb.append('}');
        } else if (o instanceof Collection) {
            sb.append('[');
            boolean primero = true;
            for (Object x : (Collection<?>) o) {
                if (!primero) sb.append(',');
                primero = false;
                escribir(sb, x);
            }
            sb.append(']');
        } else if (o instanceof Object[]) {
            escribir(sb, java.util.Arrays.asList((Object[]) o));
        } else {
            escribirCadena(sb, o.toString());
        }
    }

    private static void escribirCadena(StringBuilder sb, String s) {
        sb.append('"');
        for (int k = 0; k < s.length(); k++) {
            char c = s.charAt(k);
            switch (c) {
                case '"': sb.append("\\\""); break;
                case '\\': sb.append("\\\\"); break;
                case '\n': sb.append("\\n"); break;
                case '\r': sb.append("\\r"); break;
                case '\t': sb.append("\\t"); break;
                default:
                    if (c < 0x20) sb.append(String.format("\\u%04x", (int) c));
                    else sb.append(c);
            }
        }
        sb.append('"');
    }
}
