#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# === Dejar pedidos que leer ===
docker compose up -d --wait

docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --delete --topic pedidos --if-exists
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic pedidos --partitions 3
docker compose exec kafka sh -c '/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --reader-property parse.key=true \
  --reader-property key.separator="|" < /datos/pedidos.txt'

# === El bucle de lectura ===
# informe.py se queda esperando mensajes: córtalo con Ctrl+C
uv run python informe.py

# === El grupo guarda el sitio ===
docker compose exec kafka sh -c 'head -n 10 /datos/pedidos.txt | \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic pedidos --reader-property parse.key=true --reader-property key.separator="|"'
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group informe
uv run python informe.py

# === Un grupo nuevo puede no leer nada ===
uv run python informe.py nuevo latest
uv run python informe.py otro earliest

# === Confirmar después de trabajar ===
uv run python almacen.py --caer
uv run python almacen.py

# === Dos copias a la vez ===
# Antes, deja `uv run python informe.py` en marcha en dos terminales
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group informe --members
