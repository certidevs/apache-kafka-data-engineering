#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# === Preparar el proyecto ===
docker compose up -d --wait

docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --delete --topic pedidos --if-exists
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic pedidos --partitions 3

# === Un programa que no envía nada ===
uv run python sin_flush.py
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic pedidos

# === Preguntar qué pasó con cada pedido ===
uv run python con_entrega.py

# === Enviar los 6.273 pedidos ===
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --delete --topic pedidos --if-exists
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic pedidos --partitions 3
uv run python enviar.py
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic pedidos

# === Cuando la cola del programa se llena ===
uv run python cola_llena.py            # falla con BufferError
uv run python cola_llena_arreglada.py

# === Kafka se para a mitad ===
# En otra terminal, a los pocos segundos: docker compose kill kafka
uv run python corte.py

docker compose start kafka
