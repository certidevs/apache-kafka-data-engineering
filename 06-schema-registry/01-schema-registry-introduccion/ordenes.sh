#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Para antes los demás laboratorios: este añade Schema Registry en el puerto 8081

# === El registro, al lado de Kafka ===
docker compose down -v
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic pedidos --partitions 3

curl http://localhost:8081/subjects

# === El esquema de un pedido ===
uv run python guardar.py

curl -s http://localhost:8081/subjects/pedidos-value/versions/latest \
  | uv run python -m json.tool

# === Qué viaja en cada mensaje ===
uv run python enviar.py

docker compose exec kafka sh -c '/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --from-beginning \
  --max-messages 1 2>/dev/null | od -A d -t x1'

# === Si el registro se para ===
# Cuando lo pida, en otra terminal: docker compose stop schema-registry
uv run python sin_registro.py

docker compose start schema-registry
