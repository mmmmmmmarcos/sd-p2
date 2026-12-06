# WaterManagement · Release 2 (Curso 26/27)

Sistema de riego distribuido (Central, Estaciones WS, Operarios FO) ampliado con una oficina meteorológica,
un registro de estaciones con API REST, un Front web y tres pilares de seguridad: canal cifrado, autenticación
segura y auditoría. Enunciado: `Practica_SD2627_WaterManagement_Release2.pdf`.

## Componentes

| Módulo | Carpeta | Tecnología | Puerto(s) | Dónde corre |
|---|---|---|---|---|
| Kafka (broker) | `kafka/` | Apache Kafka 3.7.1 (KRaft) | 9092 (externo), 29092 (interno) | Railway |
| WM_Registry | `WM_Registry/` | Java, API REST HTTPS, SQLite | 8443 | Railway |
| WM_Central | `WM_Central/` | Java, sockets TLS, Kafka, SQLite | 8080 (monitores), 8000 (API_Central) | Railway |
| Front | `WM_Front/` | Node.js (sin dependencias) | 3000 | Railway |
| WM_WS_M (monitor) | `WM_WS/` | Java, TLS, HTTPS | 5000 (local, para el engine) | PC laboratorio |
| WM_WS_E (engine) | `WM_WS/` | Java, Kafka | — | PC laboratorio |
| WM_FO (operario) | `WM_FO/` | Java, Kafka | — | PC laboratorio |
| WM_W (oficina meteorológica) | `WM_W/` | Java, HTTP (OpenWeather) | — | PC laboratorio |

Todos los módulos Java se compilan con el mismo `Dockerfile` (imagen `wm-sd`). Los ficheros comunes
(`Json.java`, `Seguridad.java`, `Protocolo.java`, `KafkaUtil.java`) se copian en cada carpeta, como ya se hacía
con `Protocolo.java` y `KafkaUtil.java` en la Release 1.

## Seguridad

1. **Canal cifrado.** WM_WS_M ↔ WM_Registry usan HTTPS. WM_WS_M ↔ WM_Central usan sockets TLS 1.2/1.3.
   El certificado es autofirmado (`certs/`) y los clientes solo confían en él (*certificate pinning* con
   `certs/confianza.p12`). Lo genera `certs/generar.sh`.
2. **Autenticación.** WM_Registry devuelve a la WS una credencial aleatoria de 192 bits, **una sola vez**, y en su
   base de datos solo guarda el hash PBKDF2-HMAC-SHA256 (20 000 iteraciones, sal aleatoria). WM_Central no guarda
   credenciales: en cada `AUTH` consulta a WM_Registry (`POST /api/autenticacion`). Una WS sin alta no puede
   autenticarse. **Token caducable:** cada credencial vale `WM_TOKEN_MINUTOS` minutos (60 por defecto, variable del
   servicio `registry`). Caducada, la Central deniega el `AUTH` (`TOKEN_CADUCADO`) y el monitor la renueva solo en el
   Registry (`PUT /api/registro/{id}` presentando la anterior, que se rota) y se vuelve a autenticar.
3. **Cifrado simétrico por WS.** Tras autenticarse, WM_Central genera una clave AES-256 **única por WS** y la
   entrega al monitor, que se la pasa al engine. Todos los mensajes de Kafka entre la Central y la WS van en
   AES-256-GCM dentro de un sobre `CIF#idWS#base64(IV|cifrado|etiqueta)`. GCM autentica el mensaje (un MITM no puede
   alterarlo) y el `idWS` va como dato asociado, así que un mensaje de WS-01 no sirve como si fuera de WS-02.
4. **Revocación ("restaurar claves").** Desde el Front, la consola de la Central (`REVOCAR <ws>`) o la API
   (`DELETE /api/estaciones/{id}/clave`) se borra la clave de la WS. La estación queda fuera de servicio y su monitor
   debe re-autenticarse (opción `A` de su menú) para recibir una clave nueva. Un riego en curso se corta antes.
5. **Auditoría.** Cada evento se guarda en la tabla `auditoria` de SQLite, en `auditoria.log` (una línea JSON) y se
   consulta con `GET /api/auditoria`. Cada registro tiene fecha, nivel (INFO/AVISO/ERROR), evento, actor (WS-01,
   FO-02, WM_W, FRONT…), origen (IP) y descripción. Se auditan autenticaciones correctas y fallidas, claves emitidas y
   revocadas, riegos, fugas, averías, cambios de estado, alertas climáticas, mensajes descartados por cifrado y
   accesos a la API denegados.

## Despliegue

### 1. Parte cloud (Railway)

Un proyecto con cuatro servicios, cada uno con su `RAILWAY_DOCKERFILE_PATH`:

| Servicio | Dockerfile | Red / dominio | Variables |
|---|---|---|---|
| `kafka` | `kafka/Dockerfile` | TCP Proxy → 9092, volumen en `/var/lib/kafka/data` | `KAFKA_HEAP_OPTS=-Xmx512M -Xms256M` |
| `registry` | `Dockerfile` | TCP Proxy → 8443, volumen en `/data` | `WM_SERVICIO=registry`, `WM_TOKEN_ADMIN`, `WM_TOKEN_MINUTOS` (opcional, 60) |
| `central` | `Dockerfile` | TCP Proxy → 8080 (sockets) y dominio público → 8000 (API) | `KAFKA_BROKER`, `WM_REGISTRY=https://registry.railway.internal:8443`, `WM_TOKEN_ADMIN`, `WM_TOKEN_CLIMA`, volumen en `/data` |
| `front` | `WM_Front/Dockerfile` | dominio público → 3000 | `API_CENTRAL_URL=https://<central>.up.railway.app` |

Después de crear los servicios, copiar en `lab.env` las direcciones TCP Proxy y el dominio de la API.

> `WM_TOKEN_ADMIN` y `WM_TOKEN_CLIMA` tienen valores por defecto en el código. **Cámbialos en Railway** antes de
> la corrección. `WM_KEYSTORE_PASS` (por defecto `wmsd2627`) protege el certificado; si se cambia, hay que regenerar
> `certs/` con `WM_KEYSTORE_PASS` definido.

### 2. Laboratorio (PCs con Docker)

1. Editar `lab.env` con `CENTRAL`, `BROKER`, `REGISTRY`, `API` y, si se usa WM_W, `OPENWEATHER_KEY`.
2. `.\wm.ps1 construir` (una vez por PC).
3. **PC 2 (estaciones):** `.\wm.ps1 ws WS-01 "Parque Norte"` abre el monitor y el engine.
   En la ventana del monitor, opción **`R`** (alta en WM_Registry). Tras el alta el monitor se autentica solo en
   WM_Central y pasa la clave al engine. Con `AUTOREGISTRO=1` en `lab.env` el alta se hace al arrancar.
   Repetir con `WS-02`, `WS-03`… (o `.\wm-multi.ps1 -WS 3`).
4. **PC 1 (operarios y meteorología):** `.\wm.ps1 fo FO-01` y `.\wm.ps1 clima`.
   Las ciudades de cada estación están en `WM_W/ciudades.txt` (`WS-01=Alicante,ES`) o se cambian con `C <ws> <ciudad>`
   en el menú de WM_W, sin reiniciar nada. `WS-01=SIM:-3` simula una helada sin llamar a OpenWeather.
5. **Panel:** `.\wm.ps1 panel` abre el Front.

Comandos del monitor: `R` alta · `A` autenticar (obtener claves nuevas tras una revocación) · `B` baja · `C` consultar
registro · `E` estado.

Comandos del engine: `R [seg]` pedir riego (`R INF` sin límite) · `P` parar · `F` simular fuga / repararla ·
`K` alterar / restaurar la clave **solo en el engine** (prueba de "clave cambiada en un extremo": la Central audita
`CIFRADO_KO`, el engine descarta las órdenes y el Front lo muestra; al pulsar `K` otra vez todo vuelve a funcionar) ·
`E` estado.

### 3. Pruebas en casa

`.\wm.ps1 local` levanta Kafka, WM_Registry, WM_Central y el Front con `docker compose` (puertos 8080, 8443, 9092,
8000 y 3000 libres en el PC). Para que los módulos hablen con ellos, en `lab.env` poner
`CENTRAL=host.docker.internal:8080`, `BROKER=host.docker.internal:9092`, `REGISTRY=host.docker.internal:8443` y
`API=http://host.docker.internal:8000`. Después, `.\wm.ps1 ws WS-01` y `.\wm.ps1 fo FO-01`.

## Decisiones de diseño

- **AES-256-GCM** y no un cifrado de bloque sin autenticación: GCM detecta cualquier modificación del mensaje, lo que
  cubre el requisito de evitar ataques MITM. El IV es aleatorio de 96 bits por mensaje.
- **Una clave por WS**, guardada en SQLite. Se mantiene entre reconexiones y solo cambia si se revoca.
- **Alerta climática:** WM_W notifica por `PUT /api/alertas/{ws}`. La Central envía un mensaje de alerta a la WS.
  Si hay un riego con límite de tiempo, termina con normalidad; si es sin límite, la Central lo para como fin normal
  (motivo `ALERTA_CLIMA`), porque si no nunca terminaría. Después la WS queda fuera de servicio. Cuando el clima mejora,
  `DELETE /api/alertas/{ws}` la restaura.
- **Sincronización Central ↔ Registry:** cada 3 s la Central lee `GET /api/registro`. Una WS dada de baja en el
  Registry sale de la Central (su riego se cierra y su clave se borra). Si el Registry no responde, no se toca nada.
- **WM_FO** sin cifrado, como pide el enunciado. Solo se ha añadido su IP a los mensajes para la auditoría.

## Limitaciones conocidas

- El enlace monitor ↔ engine es local (mismo PC, misma red Docker) y **no está cifrado**. La clave viaja en claro por
  ese enlace. Es el único tramo sin cifrar entre las WS y la Central.
- Un resumen de riego que el engine envía con la clave antigua tras una revocación se descarta (queda auditado como
  `CIFRADO_KO`). El riego ya lo cerró la Central con su última telemetría.
- Kafka sin SSL/SASL/ACL y WS sin certificado propio: opcionales en el enunciado, no implementados.
- La clave privada del certificado (`certs/servidor.p12`) está en el repositorio. Es aceptable para una práctica de
  laboratorio, pero no en producción.

## Pruebas realizadas

Probado en local con Docker (Kafka + WM_Registry + WM_Central + WM_WS_M + WM_WS_E + WM_FO + WM_W, y el Front con Node):

- Compilación de todos los módulos (`docker build`).
- Alta de WS en WM_Registry por HTTPS; autenticación del monitor por TLS 1.3 y entrega de la clave al engine.
- Credencial falsa de una WS no registrada: denegada y auditada.
- Alerta de helada simulada → WS fuera de servicio → riego denegado; clima favorable → alerta cancelada → WS disponible.
- Riego de 5 s con la Central, cifrado de extremo a extremo; el riego queda guardado en SQLite (3,79 L).
- Riego del operario FO-02 por Kafka: autorizado, ejecutado y resumen devuelto al operario.
- Revocación de claves con la WS en reposo y durante un riego sin límite (el riego se cierra con motivo `CLAVE_REVOCADA`).
- Re-autenticación del monitor tras la revocación: clave nueva (huella distinta) y engine operativo.
- Reinicio de WM_Central: riegos, estaciones y clave de cada WS se conservan (misma huella) y el monitor reconecta.
- Baja de una WS en WM_Registry: WM_Central la elimina junto con su clave y su monitor queda denegado.
- Caída de WM_Registry con un monitor ya autenticado: el monitor reintenta, la WS no sale de la Central, y al volver
  el Registry se reautentica sola.
- API_Central: 401 sin token o con token incorrecto (auditado).
- Front: servidor Node arranca, sirve la página y `config.js`, bloquea `../` (403) y el script de la página es sintácticamente válido.
- WM_W: fichero de ciudades con BOM (Bloc de notas/PowerShell) se lee bien.

Prueba completa en local del 04/12/2026 (`.\wm.ps1 local` + monitor y engine con su menú):

- Menú del monitor: `A` sin alta (denegada), `R` alta, `C` consulta, `E` estado, `A` tras revocación (clave nueva), `B` baja.
- Riego pedido desde el engine (`R 5`, `R INF` + `P`), fuga `F`, y riego pedido por API_Central.
- WM_W con `SIM:-3` → alerta, riego cerrado como `ALERTA_CLIMA`, WS fuera de servicio; cambio de `ciudades.txt` en caliente → alerta cancelada y WS restaurada.
- Caídas: Registry + WM_W + Front a la vez (se sigue regando), reinicio de WM_Central (monitores, operario y claves
  se recuperan solos), Kafka, engine (`.\wm.ps1 caer`) y monitor (al relanzarlo reutiliza su credencial).
- WM_W con API key falsa: `CLIMA_KO` en la Central, la auditoría y el Front; `CLIMA_OK` al recuperarse.
- Opción `K` del engine (clave alterada en un solo extremo) y recuperación.
- Token caducable (con `WM_TOKEN_MINUTOS=1`): la Central deniega con `TOKEN_CADUCADO`, el monitor renueva y se re-autentica.
- Release 1: riego a todas las WS, bloquear durante un riego, activar, fuga durante un riego, varios operarios a la vez.
- Kafka escuchado en bruto: todo lo que va entre la Central y las WS viaja como `CIF#...`; solo `estado-red`
  (lo leen los operarios) va en claro.
- Front en Edge (captura), 60 peticiones simultáneas al Front y a la API, `.\wm.ps1 ws` abriendo sus dos ventanas.
- Arreglado: WM_Registry tardaba ~8 s por petición (DNS inverso de `HttpsServer`) y el monitor daba `Read timed out`.
  Ahora la JVM del Registry arranca con `-Djdk.net.hosts.file=/etc/hosts` (ver `Dockerfile`).
- Arreglado (06/12/2026): un operario **nuevo** lanzado con fichero (`.\wm.ps1 fo FO-09 peticiones.txt`) acababa cada
  servicio en "sin respuesta (timeout)". Su grupo de Kafka no tenía offset guardado (`latest`) y el fichero empezaba
  antes de que Kafka le asignara la partición, así que las respuestas de la Central se perdían. Ahora WM_FO espera a
  tener la partición asignada antes de enviar nada.

Prueba completa en local del 06/12/2026 tras unir la rama de Álvaro (Central en el puerto 18080 con
`PUERTO_LOCAL_CENTRAL`): alta automática y autenticación TLS 1.3; riego desde el engine; fichero de 2 peticiones de un
operario nuevo (autorizado, telemetría y resumen); `K` + riego → `CIFRADO_KO` auditado y `K` otra vez → normal;
helada `SIM:-3` durante un riego de 15 s → el riego termina con normalidad, WS fuera de servicio, y `SIM:15` → alerta
cancelada y WS activa; revocación por la API → fuera de servicio → `A` en el monitor → disponible; token caducable con
`WM_TOKEN_MINUTOS=1` (caduca, se renueva y la credencial antigua deja de valer).

**No probado todavía:** despliegue real en Railway (el despliegue anterior ya no existe: la API devuelve
"Application not found"), consulta real a OpenWeather (no hay API key) y prueba con dos PCs del laboratorio.

## Pendiente

- Crear en Railway los servicios `registry` y `front` y rellenar `REGISTRY` y `FRONT` en `lab.env`.
- Poner en Railway `WM_TOKEN_ADMIN` (servicios `central` y `registry`) y `WM_TOKEN_CLIMA` (`central`) con los mismos
  valores que `lab.env`. Si la Central o el Registry arrancan con los valores por defecto, lo avisan en su log.
- Conseguir la API key gratuita de OpenWeather y ponerla en `lab.env` (`OPENWEATHER_KEY`).
- Memoria de prácticas: borrador en `memoria/Memoria.md`. Faltan la portada con los datos de los dos, las capturas
  (lista en la sección 7) y pasarla a Word/PDF. Los prompts están en `prompts/prompts.txt`.
