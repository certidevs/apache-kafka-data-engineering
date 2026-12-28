#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# === Lo que cambia en el programa ===
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic pedidos --partitions 3
uv run python listar.py local.properties

# Con los datos de tu clúster en cloud.properties
cp -n cloud.properties.ejemplo cloud.properties
# Edita cloud.properties con tu dirección y tu clave antes de seguir
uv run python listar.py cloud.properties 2>&1 | tail -n 2


# cloud.properties lleva tu clave y ya está en el .gitignore del repositorio
git check-ignore -v cloud.properties
