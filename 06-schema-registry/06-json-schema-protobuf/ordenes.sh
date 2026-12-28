#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Para antes los demás laboratorios: este añade Schema Registry en el puerto 8081

# === El mismo pedido, tres esquemas ===
docker compose down -v
docker compose up -d --wait
docker compose exec kafka sh -c 'for f in avro json proto; do /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic pedidos-$f --partitions 3; done'
uv run python -m grpc_tools.protoc -I. --python_out=. pedido.proto

# === Cuánto ocupa ===
uv run python medir.py

# === Qué pasa al mandar algo mal ===
uv run python romper.py

# === Qué se lee sin herramientas ===
uv run python ver.py

# === Las reglas de evolución cambian ===
uv run python evolucion.py
