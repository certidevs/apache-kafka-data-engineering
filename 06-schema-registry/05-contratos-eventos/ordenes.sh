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
  --bootstrap-server localhost:9092 --create --topic pedidos --partitions 3 \
  --config retention.ms=7776000000

# === Registrar solo al integrar ===
uv run python publicar.py

# === La comprobación de cada pull request ===
uv run python comprobar.py          # OK: es la versión publicada
cp variantes/con-importe.avsc esquemas/pedidos-value.avsc
uv run python comprobar.py          # MAL: renombrar total rompe a quien lee
echo $?

# === Lo mismo con el plugin de Maven ===
mvn -q schema-registry:test-compatibility | cut -c1-300 | head -n 2 | fold -sw 90

# === En producción, sin registro automático ===
cp variantes/con-cupon.avsc esquemas/pedidos-value.avsc
uv run python productor.py          # falla: el esquema no está publicado
uv run python publicar.py
uv run python productor.py

cp variantes/original.avsc esquemas/pedidos-value.avsc   # deja el fichero como estaba
