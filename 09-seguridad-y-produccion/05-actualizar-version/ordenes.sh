#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Para antes los demás laboratorios: este clúster usa sus propios puertos

# === Tres nodos en 4.3 ===
docker compose up -d --wait
docker compose exec herramientas /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:29092 --create --topic pedidos --partitions 3 --replication-factor 3 \
  --config min.insync.replicas=2

uv run python escribir_pedidos.py > escribir.log 2> errores.log &
echo $! > escribir.pid

# === El estado de partida ===
docker compose exec herramientas /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server kafka1:29092 describe --status
docker compose exec herramientas /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:29092 --describe --topic pedidos
docker compose exec herramientas /opt/kafka/bin/kafka-features.sh \
  --bootstrap-server kafka1:29092 describe | grep metadata
tail -n 1 escribir.log

# === Actualiza un nodo ===
sed -i.bak 's/^VERSION_KAFKA1=.*/VERSION_KAFKA1=4.4.0/' .env
docker compose up -d --wait kafka1
sleep 15
docker compose exec herramientas /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server kafka1:29092 describe --replication
docker compose exec herramientas /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:29092 --describe --topic pedidos
tail -n 1 escribir.log

# === Volver atrás todavía funciona ===
sed -i.bak 's/^VERSION_KAFKA1=.*/VERSION_KAFKA1=4.3.2/' .env
docker compose up -d --wait kafka1
sleep 15
docker compose ps kafka1 --format '{{.Service}} {{.Image}} {{.Status}}'
docker compose exec herramientas /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:29092 --describe --topic pedidos

# === Actualiza los tres ===
sed -i.bak 's/^VERSION_KAFKA1=.*/VERSION_KAFKA1=4.4.0/' .env
docker compose up -d --wait kafka1
sleep 15
docker compose exec herramientas /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:29092 --describe --topic pedidos

sed -i.bak 's/^VERSION_KAFKA2=.*/VERSION_KAFKA2=4.4.0/' .env
docker compose up -d --wait kafka2
sleep 15
docker compose exec herramientas /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:29092 --describe --topic pedidos

sed -i.bak 's/^VERSION_KAFKA3=.*/VERSION_KAFKA3=4.4.0/' .env
docker compose up -d --wait kafka3
sleep 15
docker compose exec herramientas /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:29092 --describe --topic pedidos
tail -n 1 escribir.log

# === Finaliza y ya no hay vuelta ===
docker compose exec herramientas /opt/kafka/bin/kafka-features.sh \
  --bootstrap-server kafka1:29092 upgrade --release-version 4.4
docker compose exec herramientas /opt/kafka/bin/kafka-features.sh \
  --bootstrap-server kafka1:29092 describe | grep metadata
sed -i.bak 's/^VERSION_KAFKA1=.*/VERSION_KAFKA1=4.3.2/' .env
docker compose up -d kafka1
sleep 30
docker compose ps -a kafka1 --format '{{.Service}} {{.Image}} {{.Status}}'
docker compose logs kafka1 | grep -m1 'No MetadataVersion'
sed -i.bak 's/^VERSION_KAFKA1=.*/VERSION_KAFKA1=4.4.0/' .env
docker compose up -d --wait kafka1

# === ¿Se ha perdido algún pedido? ===
kill -INT $(cat escribir.pid)
sleep 5
tail -n 1 escribir.log
docker compose exec -T herramientas /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka1:29092 --topic pedidos --from-beginning --timeout-ms 15000 \
  --formatter-property print.headers=true --formatter-property print.value=false \
  > numeros.txt 2>/dev/null
echo "mensajes en pedidos: $(($(wc -l < numeros.txt)))"
echo "números distintos: $(($(sort -u numeros.txt | wc -l)))"

cp .env.inicial .env   # deja las versiones de partida
