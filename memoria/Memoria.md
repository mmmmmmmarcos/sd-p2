# Memoria de prácticas · WaterManagement · Release 2

**Sistemas Distribuidos · Curso 2026/27**
**Práctica no guiada: Seguridad y API REST**

| | |
|---|---|
| Alumnos | Marcos [apellidos] · Álvaro [apellidos] |
| Grupo de prácticas | [grupo] |
| Profesor | [profesor] |
| Fecha de entrega | semana del 13/12/2026 |
| Repositorio | https://github.com/mmmmmmmarcos/sd-p2 |

> Borrador. Antes de entregar: completar la portada, insertar las capturas de la sección 7 y exportar a PDF.

---

## 1. Introducción

La Release 2 amplía el sistema de riego distribuido de la Release 1 (WM_Central, estaciones WM_WS y operarios WM_FO)
siguiendo una arquitectura orientada a servicios (SOA):

- **WM_Registry:** registro de estaciones con API REST sobre HTTPS.
- **WM_W:** oficina meteorológica que consume la API REST de OpenWeather.
- **API_Central:** API REST propia de la Central, que consumen el Front y WM_W.
- **Front:** panel web en Node.js.
- **Tres pilares de seguridad:** canal cifrado, autenticación segura con cifrado simétrico por estación, y auditoría.

El despliegue es mixto. La parte cloud (Kafka, WM_Registry, WM_Central con API_Central y SQLite, y el Front) va en
Railway. Los módulos de campo se ejecutan en los PCs del laboratorio dentro de Docker.

## 2. Arquitectura

| Módulo | Carpeta | Tecnología | Puertos | Dónde se ejecuta |
|---|---|---|---|---|
| Kafka | `kafka/` | Apache Kafka 3.7.1 (KRaft) | 9092 externo / 29092 interno | Railway |
| WM_Registry | `WM_Registry/` | Java 17, `HttpsServer`, SQLite | 8443 | Railway |
| WM_Central + API_Central | `WM_Central/` | Java 17, sockets TLS, Kafka, SQLite, `HttpServer` | 8080 (monitores), 8000 (API) | Railway |
| Front | `WM_Front/` | Node.js sin dependencias | 3000 | Railway |
| WM_WS_M (monitor) | `WM_WS/` | Java 17, TLS, HTTPS | 5000 (local, para el engine) | PC laboratorio 2 |
| WM_WS_E (engine) | `WM_WS/` | Java 17, Kafka | — | PC laboratorio 2 |
| WM_FO (operario) | `WM_FO/` | Java 17, Kafka | — | PC laboratorio 1 |
| WM_W (meteorología) | `WM_W/` | Java 17, cliente HTTP (OpenWeather) | — | PC laboratorio 1 |

**Comunicaciones:**

| Origen → destino | Canal | Protección |
|---|---|---|
| WM_WS_M → WM_Registry | REST sobre HTTPS | TLS con certificado autofirmado y *pinning* |
| WM_WS_M ↔ WM_Central | Socket TLS 1.2/1.3 (`AUTH`, `HEALTH`) | TLS + mensajes `HEALTH` cifrados con la clave AES de la WS |
| WM_Central ↔ WM_WS_E | Kafka (`ordenes-ws`, `eventos-ws`) | AES-256-GCM por WS (sobre `CIF#idWS#...`) |
| WM_FO ↔ WM_Central | Kafka (`peticiones-fo`, `notificaciones-fo`, `estado-red`) | Sin cifrar (el enunciado no lo exige) |
| WM_W → OpenWeather | REST HTTPS (*Current weather data*) | API key |
| WM_W → API_Central | REST (`PUT /api/clima`, `PUT/DELETE /api/alertas`) | Token `X-WM-Token` (WM_TOKEN_CLIMA) |
| Front → API_Central | REST JSON | Lectura libre; las acciones exigen el token de administrador |
| WM_Central → WM_Registry | REST HTTPS (`POST /api/autenticacion`, `GET /api/registro`) | TLS |

[CAPTURA 0: diagrama de la arquitectura]

## 3. Descripción de los componentes

### 3.1 WM_Registry

Registra las estaciones mediante una API REST sobre HTTPS.

| Método | Ruta | Función |
|---|---|---|
| GET | `/api/registro` | Lista las WS dadas de alta (la usa WM_Central para sincronizarse cada 3 s) |
| GET | `/api/registro/{id}` | Datos de una WS (nunca devuelve la credencial) |
| PUT | `/api/registro/{id}` | Alta `{"ubicacion"}` → 201 con la credencial. Si ya existe, actualiza y rota la credencial presentando la actual (`X-WS-Credencial`) |
| DELETE | `/api/registro/{id}` | Baja (con la credencial de la WS o el token de administrador) |
| POST | `/api/autenticacion` | `{"id","credencial"}` → válida, incorrecta o caducada (la usa WM_Central) |

- **Credencial:** aleatoria de 192 bits. Se devuelve una sola vez. En la BD solo se guarda su hash
  PBKDF2-HMAC-SHA256 (20 000 iteraciones, sal aleatoria).
- **Token caducable:** cada credencial vale `WM_TOKEN_MINUTOS` minutos (60 por defecto). Caducada, la Central deniega
  con `TOKEN_CADUCADO` y el monitor la renueva solo.

### 3.2 WM_Central y API_Central

Mantiene la funcionalidad de la Release 1 (riegos, bloqueos, fugas, averías, operarios, SQLite) y añade:

1. **Autenticación de las WS** con las credenciales del Registry. Una WS sin alta recibe una denegación.
2. **Clave AES-256 única por WS**, generada al autenticarse y entregada al monitor por el socket TLS.
3. **Revocación de claves ("restaurar claves")** desde la consola (`REVOCAR <ws>`), el Front o
   `DELETE /api/estaciones/{id}/clave`. La WS queda fuera de servicio hasta que su monitor se re-autentica (opción `A`).
4. **Alertas climáticas:** al recibir una alerta de WM_W envía la orden de parada a la WS. El riego en curso termina
   con normalidad y después la WS pasa a fuera de servicio. Cuando se cancela la alerta, la WS se restaura.
5. **Auditoría** (sección 4.4).

API_Central:

| Método | Ruta | Función |
|---|---|---|
| GET | `/api/sistema` | Estado general (Kafka, Registry, WM_W) |
| GET | `/api/estaciones[/{id}]` | Estado, registro, activación, token, riego, clima y alerta de cada WS |
| POST / DELETE | `/api/estaciones/{id}/riego` | Iniciar / parar un riego [admin] |
| PUT / DELETE | `/api/estaciones/{id}/bloqueo` | Bloquear / activar [admin] |
| DELETE | `/api/estaciones/{id}/clave` | Restaurar claves (revocación) [admin] |
| GET / PUT | `/api/operarios[/{id}]` | Operarios registrados y conectados / alta de operario [admin] |
| GET | `/api/riegos` | Riegos en curso e historial |
| GET | `/api/auditoria` | Registro de auditoría con filtros (`limite`, `nivel`, `actor`, `evento`) |
| GET / PUT | `/api/clima[/{id}]` | Clima de cada WS / informe de WM_W [clima] |
| GET / PUT / DELETE | `/api/alertas[/{id}]` | Alertas activas / notificar / cancelar [clima] |

### 3.3 WM_WS_M (monitor)

Su menú tiene estas opciones:

| Opción | Acción |
|---|---|
| `R` | Alta en WM_Registry por HTTPS; recibe y guarda la credencial |
| `A` | (Re)autenticación en la Central para obtener claves nuevas |
| `B` | Baja |
| `C` | Consultar el registro |
| `E` | Estado |

- Se conecta a la Central por TLS, se autentica con `AUTH#id#credencial` y recibe la clave AES, que pasa al engine.
- Cada segundo comprueba la salud del engine y la envía cifrada a la Central.
- Si la credencial ha caducado, la renueva en el Registry y se vuelve a autenticar.

### 3.4 WM_WS_E (engine)

Ejecuta los riegos y cifra y descifra con la clave de la WS todo lo que intercambia con la Central por Kafka.

| Opción | Acción |
|---|---|
| `R [seg]` | Pedir un riego |
| `P` | Parar el riego |
| `F` | Simular una fuga |
| `K` | Alterar o restaurar la clave **solo en el engine**, para demostrar que la Central rechaza los mensajes (`CIFRADO_KO`) |
| `E` | Estado |

### 3.5 WM_FO (operario)

Sin cambios funcionales respecto a la Release 1 y sin cifrado, como indica el enunciado. Solo añade su IP para la
auditoría. Puede leer un fichero de peticiones (una cada 4 s tras terminar la anterior).

### 3.6 WM_W (oficina meteorológica)

- Cada 4 s consulta *Current weather data* de OpenWeather para la ciudad de cada WS.
- Si la temperatura baja de 0 ºC o llueve, notifica la alerta a API_Central. Cuando el clima vuelve a ser favorable,
  la cancela.
- Las ciudades están en `WM_W/ciudades.txt`. El fichero se relee en caliente y también se cambian con la opción
  `C <ws> <ciudad>` del menú, sin reiniciar nada.
- `SIM:-3` y `SIM:LLUVIA` simulan el clima para las pruebas.
- Si no puede acceder a OpenWeather, la Central y el Front muestran "Imposible acceder al clima" (`CLIMA_KO`).

### 3.7 Front

Página web en Node.js que consulta API_Central cada segundo. Muestra:

- Por cada WS: registro, activación, token, riego, clima y alerta.
- Los operarios.
- Los mensajes de error y de WM_W.
- La auditoría.

Permite revocar claves, bloquear o activar y regar, pidiendo el token de administrador.

[CAPTURA 1: Front con varias WS]

## 4. Seguridad

### 4.1 Canal cifrado (WS ↔ Registry y WS ↔ Central)

- Monitor ↔ Registry: HTTPS. Monitor ↔ Central: sockets TLS 1.2/1.3.
- El certificado del servidor es autofirmado (`certs/servidor.p12`, generado por `certs/generar.sh`).
- Los clientes solo confían en `certs/confianza.p12` (*certificate pinning*), así que un servidor falso no puede
  hacerse pasar por el Registry o la Central.

### 4.2 Autenticación segura

- La credencial se genera en el Registry, viaja solo por TLS y se almacena como hash con sal (PBKDF2).
- Un robo de la BD del Registry no permite autenticarse.
- WM_Central no guarda credenciales: en cada `AUTH` pregunta al Registry.
- La credencial caduca y se rota al renovarse.

### 4.3 Cifrado simétrico Central ↔ WS

- **Algoritmo:** AES-256-GCM con un IV aleatorio de 96 bits por mensaje.
- **Por qué GCM:** es un cifrado autenticado. Además de ocultar el contenido, detecta cualquier modificación, así que
  un atacante *Man in the Middle* no puede leer ni alterar los mensajes sin que se note.
- **Sobre de cada mensaje:** `CIF#idWS#base64(IV | cifrado | etiqueta)`. El `idWS` va como dato asociado (AAD), de
  modo que un mensaje de WS-01 no puede reenviarse como si fuera de WS-02.
- **Mensajes rechazados:** los que no se pueden descifrar se descartan y se auditan (`CIFRADO_KO`). Los que llegan
  sin cifrar se descartan como `MENSAJE_NO_CIFRADO`.

### 4.4 Auditoría

Cada evento se guarda en la tabla `auditoria` de SQLite y en `auditoria.log` (una línea JSON por evento), y se
consulta con `GET /api/auditoria` y desde el Front. Cada registro tiene:

- fecha y hora;
- nivel (INFO, AVISO o ERROR);
- evento;
- actor (WS-01, FO-02, WM_W, FRONT…);
- origen (IP);
- descripción.

| Tipo | Eventos auditados |
|---|---|
| Autenticación y claves | `AUTH_OK`, `AUTH_KO`, `TOKEN_CADUCADO`, `CLAVE_EMITIDA`, `CLAVE_REVOCADA` |
| Riegos | `RIEGO_AUTORIZADO`, `RIEGO_DENEGADO`, `RIEGO_FIN` |
| Incidencias | `FUGA`, `AVERIA`, `ESTADO_WS`, `BLOQUEO` |
| Clima | `ALERTA_CLIMA`, `FIN_ALERTA_CLIMA`, `CLIMA_KO` |
| Seguridad | `CIFRADO_KO`, `SUPLANTACION`, `API_DENEGADA` |
| Operarios | `FO_CONECTADO`, `FO_DESCONECTADO` |
| Registro | `WS_ALTA`, `WS_BAJA` |

[CAPTURA 2: auditoría en el Front]

## 5. Guía de despliegue paso a paso

### 5.1 Parte cloud (Railway)

1. Crear un proyecto en Railway conectado al repositorio de GitHub.
2. Crear cuatro servicios. Cada uno usa la variable `RAILWAY_DOCKERFILE_PATH` para indicar su Dockerfile:

| Servicio | Dockerfile | Red | Variables |
|---|---|---|---|
| `kafka` | `kafka/Dockerfile` | TCP Proxy → 9092; volumen `/var/lib/kafka/data` | `KAFKA_HEAP_OPTS=-Xmx512M -Xms256M` |
| `registry` | `Dockerfile` | TCP Proxy → 8443; volumen `/data` | `WM_SERVICIO=registry`, `WM_TOKEN_ADMIN`, `WM_TOKEN_MINUTOS` |
| `central` | `Dockerfile` | TCP Proxy → 8080; dominio público → 8000; volumen `/data` | `KAFKA_BROKER`, `WM_REGISTRY=https://registry.railway.internal:8443`, `WM_TOKEN_ADMIN`, `WM_TOKEN_CLIMA` |
| `front` | `WM_Front/Dockerfile` | dominio público → 3000 | `API_CENTRAL_URL=https://<central>.up.railway.app` |

3. Copiar en `lab.env` las direcciones que da Railway:
   - `CENTRAL` y `BROKER`: los TCP Proxy de la Central y de Kafka.
   - `REGISTRY`: el TCP Proxy del Registry.
   - `API` y `FRONT`: los dominios públicos de la API y del Front.

[CAPTURA 3: servicios en Railway]

### 5.2 PCs del laboratorio (Windows con Docker Desktop)

1. Clonar el repositorio y editar `lab.env` (direcciones de Railway y `OPENWEATHER_KEY`).
2. `.\wm.ps1 construir`: construye la imagen `wm-sd` (una vez por PC).
3. **PC 2 (estaciones):**
   - `.\wm.ps1 ws WS-01 "Parque Norte"` abre el monitor y el engine en dos ventanas.
   - En el monitor, opción `R` para darse de alta.
   - Repetir con `WS-02`, `WS-03`…, o lanzar varias con `.\wm-multi.ps1 -WS 3`.
4. **PC 1 (operarios y meteorología):** `.\wm.ps1 fo FO-01 [peticiones.txt]` y `.\wm.ps1 clima`.
5. `.\wm.ps1 panel` abre el Front.
6. Durante la corrección se cambian las ciudades editando `WM_W\ciudades.txt` o con `C <ws> <ciudad>` en WM_W.

Para probar en un solo PC: `.\wm.ps1 local` levanta la parte cloud con `docker compose`. Si el puerto 8080 está
ocupado, cambiar `PUERTO_LOCAL_CENTRAL` en `lab.env`.

## 6. Pruebas realizadas

| # | Prueba | Resultado |
|---|---|---|
| 1 | Alta de una WS en el Registry por HTTPS | 201 con la credencial y su caducidad |
| 2 | Autenticación de una WS sin alta | Denegada por la Central y auditada (`AUTH_KO`) |
| 3 | Autenticación correcta | TLS 1.3; clave AES entregada al monitor y al engine; WS disponible |
| 4 | Riego pedido desde el engine (`R 8`) | Autorizado, ejecutado y guardado en SQLite |
| 5 | Fichero de un operario nuevo con 2 peticiones | Autorizadas, telemetría y resumen al operario, 4 s entre peticiones |
| 6 | `K` en el engine + petición de riego | La Central descarta el mensaje (`CIFRADO_KO`); con `K` otra vez todo vuelve a la normalidad |
| 7 | Helada simulada (`SIM:-3`) durante un riego de 15 s | El riego termina con normalidad y la WS pasa a fuera de servicio |
| 8 | Clima favorable (`SIM:15`) | WM_W cancela la alerta y la WS se restaura |
| 9 | Revocación de claves desde la API o el Front | WS fuera de servicio; con `A` en el monitor obtiene clave nueva y vuelve a estar disponible |
| 10 | Token caducable (`WM_TOKEN_MINUTOS=1`) | Caduca, se renueva rotando la credencial y la antigua deja de valer |
| 11 | Llamada a la API sin token o con token incorrecto | 401, auditado como `API_DENEGADA` |
| 12 | Caída y reinicio de la Central, Kafka, engine y monitor | Los componentes se recuperan solos |
| 13 | Kafka escuchado en bruto | Todo el tráfico Central ↔ WS va como `CIF#...` |

Ver también la sección "Pruebas realizadas" del `Readme.md`.

## 7. Capturas del funcionamiento integrado

Hacerlas con el sistema desplegado en Railway y los dos PCs:

1. Servicios de Railway en marcha.
2. Monitor: alta (`R`) con la credencial recibida y autenticación TLS.
3. Engine con la clave recibida (huella) y un riego.
4. Operario ejecutando un fichero de peticiones.
5. WM_W consultando OpenWeather con ciudades reales, y una alerta con `SIM:-3`.
6. Front: panel general, una WS en alerta climática y una WS con las claves revocadas.
7. Auditoría en el Front, o `GET /api/auditoria`.
8. Prueba de `K` (`CIFRADO_KO`).
9. Consola de la Central.

## 8. Limitaciones conocidas

- El enlace monitor ↔ engine es local (mismo PC) y no está cifrado.
- Kafka sin SSL/SASL/ACL y WS sin certificado propio: son opcionales en el enunciado y no están implementados.
- La clave privada del certificado autofirmado está en el repositorio. Es aceptable en el laboratorio, pero no en
  producción.

## 9. Uso de asistentes de IA

Como exige el enunciado, los prompts utilizados están en `prompts/prompts.txt`. Las herramientas se han usado como
apoyo, y todo el código entregado lo conocen y lo saben defender ambos miembros del grupo.

## Anexo: código fuente

El código completo está en el repositorio (carpetas `WM_Central`, `WM_Registry`, `WM_WS`, `WM_FO`, `WM_W`,
`WM_Front`, `kafka`) y se entrega junto a esta memoria.
