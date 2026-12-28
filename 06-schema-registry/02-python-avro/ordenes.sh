#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Para antes los demás laboratorios: este añade Schema Registry en el puerto 8081

# === Preparar la carpeta ===
docker compose down -v
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic pedidos --partitions 3

# === El cargador ===
uv run python productor.py

# === Un importe que es texto ===
# Falla a propósito: el importe va como texto
uv run python mal.py

# === Leer sin conocer el esquema ===
uv run python lector.py

# === Un mensaje en JSON en el mismo topic ===
echo '{"pedido_id": 56274, "total": "12.50"}' \
  | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic pedidos
uv run python lector.py
