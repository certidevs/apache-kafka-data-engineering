#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Si tienes en marcha el laboratorio de un nodo, páralo antes (docker compose stop en su carpeta)

# === Tres nodos en tu equipo ===
docker compose up -d --wait
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:29092 --create --topic pedidos \
  --partitions 3 --replication-factor 3 --config min.insync.replicas=2
docker compose exec kafka-1 sh -c 'head -n 100 /datos/pedidos.txt |
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka-1:29092 \
  --topic pedidos --reader-property parse.key=true --reader-property key.separator=\|'
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:29092 --describe --topic pedidos

# === Apagar un nodo ===
docker compose stop kafka-3
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:29092 --describe --topic pedidos
docker compose exec kafka-1 sh -c 'sed -n 101,110p /datos/pedidos.txt |
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka-1:29092 \
  --topic pedidos --reader-property parse.key=true --reader-property key.separator=\|'
docker compose exec kafka-1 /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server kafka-1:29092 --topic pedidos

# === Apagar dos nodos ===
docker compose stop kafka-2
docker compose exec kafka-1 sh -c 'sed -n 111p /datos/pedidos.txt |
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka-1:29092 \
  --topic pedidos --reader-property parse.key=true --reader-property key.separator=\|'
docker compose exec kafka-1 sh -c '/opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server kafka-1:29092 describe --status 2>&1 |
  grep -m 1 -o "TimeoutException[^,]*"'

# === Volver a encender ===
docker compose start kafka-2 kafka-3
sleep 20
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:29092 --describe --topic pedidos
docker compose exec kafka-1 /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server kafka-1:29092 --topic pedidos

# === La réplica no es una copia de seguridad ===
docker compose exec kafka-1 sh -c 'echo "{\"version\":1,\"partitions\":
  [{\"topic\":\"pedidos\",\"partition\":0,\"offset\":10}]}" > /tmp/borrar.json &&
  /opt/kafka/bin/kafka-delete-records.sh --bootstrap-server kafka-1:29092 \
  --offset-json-file /tmp/borrar.json'
docker compose --progress quiet stop kafka-1
docker compose exec kafka-2 /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server kafka-2:29092 --topic pedidos --time earliest
