#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Para antes los demás laboratorios: este añade Schema Registry en el puerto 8081

# === El registro y el pedido ===
docker compose down -v
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic pedidos --partitions 3

# === Ocho cambios contra el registro ===
uv run python probar.py

# === Lo que contesta el registro al rechazar ===
uv run python enviar.py importe cupon

# === La variante transitiva ===
uv run python transitivo.py

# === Un cambio incompatible que hay que hacer ===
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic pedidos-v2 --partitions 3
uv run python llenar.py
uv run python traducir.py
uv run python traducir.py

# === Cambiar el nivel ===
curl -X PUT http://localhost:8081/config/pedidos-value \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"compatibility": "FULL_TRANSITIVE"}'
curl -X DELETE http://localhost:8081/config/pedidos-value
