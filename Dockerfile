# Imagen unica de WaterManagement - Release 2 (WM_Central, WM_Registry, WM_WS_M, WM_WS_E, WM_FO y WM_W).
#  - En Railway se usa para los servicios "central" (por defecto) y "registry" (variable WM_SERVICIO=registry).
#  - En el laboratorio se usa para lanzar monitores, engines, operarios y WM_W (scripts wm.ps1 / wm.sh).
# El codigo se compila UNA vez al construir la imagen; en la correccion solo se ejecuta.
# (El Front web es Node.js y tiene su propia imagen: WM_Front/Dockerfile.)

FROM eclipse-temurin:17-jdk-jammy AS build
WORKDIR /src
COPY lib/ lib/
COPY WM_Central/ WM_Central/
COPY WM_Registry/ WM_Registry/
COPY WM_WS/ WM_WS/
COPY WM_FO/ WM_FO/
COPY WM_W/ WM_W/
RUN javac -encoding UTF-8 -cp "lib/*" -d /out/central  WM_Central/*.java \
 && javac -encoding UTF-8 -cp "lib/*" -d /out/registry WM_Registry/*.java \
 && javac -encoding UTF-8 -cp "lib/*" -d /out/ws       WM_WS/*.java \
 && javac -encoding UTF-8 -cp "lib/*" -d /out/fo       WM_FO/*.java \
 && javac -encoding UTF-8              -d /out/w        WM_W/*.java

FROM eclipse-temurin:17-jre-jammy
WORKDIR /app
COPY lib/ lib/
COPY --from=build /out/ clases/
COPY certs/servidor.p12 certs/confianza.p12 certs/
COPY WM_FO/peticiones.txt WM_W/ciudades.txt ./

# Parametros (se pueden cambiar con variables de entorno en Railway / docker compose)
#   WM_SERVICIO      central | registry
#   WM_REGISTRY      URL de WM_Registry vista desde la Central (red privada de Railway)
#   WM_TOKEN_ADMIN / WM_TOKEN_CLIMA / WM_KEYSTORE_PASS: secretos (CAMBIARLOS en Railway)
#   WM_TOKEN_MINUTOS (registry): minutos que dura cada credencial de una WS (token caducable, 60 por defecto)
ENV WM_SERVICIO=central \
    PUERTO_SOCKET=8080 \
    KAFKA_BROKER=kafka.railway.internal:29092 \
    PORT=8000 \
    DB_PATH=/data/riego_sd.db \
    PUERTO_REGISTRY=8443 \
    DB_REGISTRY=/data/registry.db \
    WM_REGISTRY=https://registry.railway.internal:8443 \
    TZ=Europe/Madrid

EXPOSE 8080 8000 8443
# WM_Registry: -Djdk.net.hosts.file=/etc/hosts evita la resolucion DNS inversa que HttpsServer hace de la IP de cada
# cliente (en Docker Desktop / proxies tarda ~8 s por peticion y el monitor daba "Read timed out").
CMD ["sh", "-c", "if [ \"$WM_SERVICIO\" = registry ]; then exec java -Djdk.net.hosts.file=/etc/hosts -cp 'lib/*:clases/registry' WM_Registry $PUERTO_REGISTRY $DB_REGISTRY; else exec java -cp 'lib/*:clases/central' WM_Central $PUERTO_SOCKET $KAFKA_BROKER $PORT $DB_PATH $WM_REGISTRY; fi"]
