#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# === Preguntar quién manda ===
docker compose down -v
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic pedidos --partitions 3 --replication-factor 1
docker compose exec kafka sh -c '/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --reader-property parse.key=true \
  --reader-property key.separator=\| < /datos/pedidos.txt'

docker compose exec kafka /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server localhost:9092 describe --status

# === Cada partición tiene un líder ===
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic pedidos

# === Dónde están los pedidos en el disco ===
docker compose exec kafka ls -l /var/lib/kafka/data/pedidos-0/
docker compose exec kafka sh -c '/opt/kafka/bin/kafka-dump-log.sh --print-data-log \
  --files /var/lib/kafka/data/pedidos-0/00000000000000000000.log | head -n 5 | cut -c1-120'

# === La dirección que te devuelve el broker ===
docker compose --progress quiet run --rm --no-deps kafka sh -c \
  '/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list 2>&1 |
  head -n 3 | cut -c 27-140'

docker compose --progress quiet run --rm --no-deps kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
