#!/bin/sh
# Genera el certificado autofirmado de la practica (solo hace falta UNA vez; el resultado se sube al repositorio
# para que la parte cloud y los PCs del laboratorio usen el mismo).
#
#   servidor.p12  -> keystore con la clave privada + certificado. Lo usan WM_Registry (HTTPS) y WM_Central (sockets TLS).
#   confianza.p12 -> truststore SOLO con el certificado (sin clave privada). Lo usan los clientes: WM_WS_M y WM_Central
#                    (cuando llama a WM_Registry). Los clientes solo confian en este certificado (certificate pinning).
#   servidor.crt  -> el certificado en formato PEM, por si se quiere inspeccionar (openssl x509 -in servidor.crt -text).
#
# Ejecutar desde la raiz del proyecto (necesita keytool, incluido en cualquier JDK):
#   sh certs/generar.sh
# o, sin JDK instalado, con Docker:
#   docker run --rm -v "$PWD:/src" -w /src eclipse-temurin:17-jdk-jammy sh certs/generar.sh
set -e
PASS="${WM_KEYSTORE_PASS:-wmsd2627}"
cd "$(dirname "$0")"
rm -f servidor.p12 confianza.p12 servidor.crt

keytool -genkeypair -alias wm-servidor -keyalg RSA -keysize 3072 -validity 1095 \
  -dname "CN=WaterManagement SD 26-27, OU=Practica SD, O=WaterManagement, C=ES" \
  -ext "SAN=dns:localhost,dns:central,dns:registry,dns:central.railway.internal,dns:registry.railway.internal,dns:host.docker.internal,ip:127.0.0.1" \
  -keystore servidor.p12 -storetype PKCS12 -storepass "$PASS" -keypass "$PASS"

keytool -exportcert -rfc -alias wm-servidor -keystore servidor.p12 -storepass "$PASS" -file servidor.crt
keytool -importcert -noprompt -alias wm-servidor -file servidor.crt -keystore confianza.p12 -storetype PKCS12 -storepass "$PASS"

echo "Certificados generados en certs/ (password: variable WM_KEYSTORE_PASS)"
keytool -list -v -keystore confianza.p12 -storepass "$PASS" | grep -E "Owner|Propietario|SHA256|Valid|V.lido" || true
