#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Para antes los demás laboratorios: este clúster usa sus propios puertos

# === Kafka necesita un plugin de almacenamiento ===
# El plugin de almacenamiento (no se sube al repositorio)
mkdir -p plugins almacen
chmod 777 almacen
curl -fsSLo core-1.2.1.tgz \
  https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/releases/download/v1.2.1/core-1.2.1.tgz
curl -fsSLo filesystem-1.2.1.tgz \
  https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/releases/download/v1.2.1/filesystem-1.2.1.tgz
tar xzf core-1.2.1.tgz -C plugins
tar xzf filesystem-1.2.1.tgz -C plugins
docker compose up -d --wait

# === Ver cómo salen los segmentos ===
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 --create --topic pedidos \
  --partitions 3 --replication-factor 1 \
  --config remote.storage.enable=true --config segment.bytes=1048576 \
  --config local.retention.ms=60000 --config retention.ms=86400000 \
  --config file.delete.delay.ms=1000
cat datos/pedidos.txt datos/pedidos.txt datos/pedidos.txt |
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:29092 --topic pedidos \
  --reader-property parse.key=true --reader-property 'key.separator=|'
docker compose exec -T kafka ls /var/lib/kafka/data/pedidos-0 | grep '\.log$'

# Espera a que caduque la copia local
sleep 90
docker compose exec -T kafka ls /var/lib/kafka/data/pedidos-0 | grep '\.log$'
find almacen -path '*/0/*.log' | sed 's|.*/||' | sort

# === Leer lo que ya solo está fuera ===
uv run python leer_offset.py

# === Qué cambia con S3 y qué no se puede ===
# Falla a propósito: no admite la compactación
docker compose exec kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka:29092 \
  --alter --entity-type topics --entity-name pedidos \
  --add-config cleanup.policy=compact 2>&1 | grep -m1 Exception

# === Cuánto disco ahorra ===
uv run python calcular_disco.py
