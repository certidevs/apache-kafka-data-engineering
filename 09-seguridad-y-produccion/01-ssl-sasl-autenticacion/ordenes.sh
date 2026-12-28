#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Para antes los demás laboratorios: este clúster usa sus propios puertos

# === Certificados en PEM, sin JKS ===
# Los certificados se crean en certs/ y git los ignora
mkdir -p certs
openssl req -x509 -newkey rsa:2048 -nodes -days 365 \
  -keyout certs/ca.key -out certs/ca.crt -subj "/CN=Brujula-CA"
openssl req -newkey rsa:2048 -nodes \
  -keyout certs/kafka.key -out certs/kafka.csr -subj "/CN=localhost"
printf "subjectAltName=DNS:localhost,DNS:kafka,IP:127.0.0.1\n" > certs/ext.cnf
openssl x509 -req -days 365 -in certs/kafka.csr \
  -CA certs/ca.crt -CAkey certs/ca.key -CAcreateserial \
  -extfile certs/ext.cnf -out certs/kafka.crt
cat certs/kafka.key certs/kafka.crt certs/ca.crt > certs/kafka.pem
chmod 644 certs/ca.crt certs/kafka.pem
openssl x509 -in certs/kafka.crt -noout -subject
openssl x509 -in certs/kafka.crt -noout -text | grep -A1 "Alternative"

# === Un broker KRaft con SCRAM-SHA-512 ===
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 --command-config /certs/admin.properties \
  --create --topic pedidos --partitions 3 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server kafka:29092 --command-config /certs/admin.properties \
  --alter --add-config 'SCRAM-SHA-512=[iterations=8192,password=clave-web-1]' \
  --entity-type users --entity-name web

# === Tres intentos desde la consola ===
# Los dos primeros fallan a propósito
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
  --command-config /certs/plain.properties --list 2>&1 | grep -m1 Exception
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
  --command-config /certs/web-mal.properties --list 2>&1 | grep -m1 Exception
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
  --command-config /certs/web.properties --list

# === Cambiar una contraseña sin parar el broker ===
# Desde tu equipo, con TLS: sin cifrar, con clave mala y con la buena
KAFKA_PASS="clave-web-1" uv run python probar_ssl.py
docker compose exec kafka /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server kafka:29092 --command-config /certs/admin.properties \
  --alter --add-config 'SCRAM-SHA-512=[iterations=8192,password=clave-web-2]' \
  --entity-type users --entity-name web

docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
  --command-config /certs/web.properties --list 2>&1 | grep -m1 Exception
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
  --command-config /certs/web-2.properties --list
