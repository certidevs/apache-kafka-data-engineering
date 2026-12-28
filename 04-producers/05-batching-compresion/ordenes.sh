#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# === Mide con pedidos de verdad ===
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
  --create --topic primera --partitions 3

docker compose exec kafka /opt/kafka/bin/kafka-producer-perf-test.sh --bootstrap-server kafka:29092 \
  --topic primera --num-records 200000 --payload-file /datos/pedidos.txt --throughput -1

# === Cuatro configuraciones, tres veces cada una ===
docker compose cp medir.sh kafka:/tmp/medir.sh
docker compose exec kafka sh /tmp/medir.sh

# === Con poco tráfico manda linger.ms ===
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
  --create --topic poco --partitions 3
docker compose exec kafka sh -c "/opt/kafka/bin/kafka-producer-perf-test.sh --bootstrap-server kafka:29092 \
  --topic poco --num-records 1000 --warmup-records 200 --throughput 100 --payload-file /datos/pedidos.txt \
  --command-property linger.ms=5 --print-metrics | grep -E 'steady state records|records-per-request-avg'"
docker compose exec kafka sh -c "/opt/kafka/bin/kafka-producer-perf-test.sh --bootstrap-server kafka:29092 \
  --topic poco --num-records 1000 --warmup-records 200 --throughput 100 --payload-file /datos/pedidos.txt \
  --command-property linger.ms=20 --print-metrics | grep -E 'steady state records|records-per-request-avg'"

# === La compresión necesita lotes llenos ===
docker compose exec kafka sh -c "/opt/kafka/bin/kafka-producer-perf-test.sh --bootstrap-server kafka:29092 \
  --topic poco --num-records 1000 --throughput 100 --payload-file /datos/pedidos.txt \
  --command-property compression.type=zstd --print-metrics 2>/dev/null | grep compression-rate-avg"
docker compose exec kafka sh -c "/opt/kafka/bin/kafka-producer-perf-test.sh --bootstrap-server kafka:29092 \
  --topic primera --num-records 200000 --throughput -1 --payload-file /datos/pedidos.txt \
  --command-property compression.type=zstd --print-metrics 2>/dev/null | grep compression-rate-avg"
