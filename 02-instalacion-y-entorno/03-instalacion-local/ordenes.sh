#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Para Docker si usa el puerto 9092 (docker compose down en la carpeta de la otra lección)

# === Java antes que Kafka ===
java -version

# === Descargar y comprobar la firma ===
# Los ficheros descargados quedan en esta carpeta y git los ignora
curl -sSLO https://archive.apache.org/dist/kafka/4.4.0/kafka_2.13-4.4.0.tgz
curl -sSLO https://archive.apache.org/dist/kafka/4.4.0/kafka_2.13-4.4.0.tgz.asc
curl -sSLO https://archive.apache.org/dist/kafka/4.4.0/kafka_2.13-4.4.0.tgz.sha512
curl -sSLO https://downloads.apache.org/kafka/KEYS

gpg --quiet --import KEYS
gpg --verify kafka_2.13-4.4.0.tgz.asc kafka_2.13-4.4.0.tgz

gpg --print-md SHA512 kafka_2.13-4.4.0.tgz
cat kafka_2.13-4.4.0.tgz.sha512

# === Formatear la carpeta de datos ===
tar -xzf kafka_2.13-4.4.0.tgz
cd kafka_2.13-4.4.0

KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
bin/kafka-storage.sh format --standalone -t $KAFKA_CLUSTER_ID -c config/server.properties

# === Arrancar, comprobar y parar ===
# Si el broker tarda, espera unos segundos antes de crear el topic
bin/kafka-server-start.sh -daemon config/server.properties
bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic pedidos --partitions 3
ls -1 /tmp/kraft-combined-logs
cat /tmp/kraft-combined-logs/meta.properties
grep "Kafka Server started" logs/server.log

echo '788|{"pedido_id": 1}' | bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic pedidos \
  --reader-property parse.key=true --reader-property 'key.separator=|'
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic pedidos --from-beginning --max-messages 1

bin/kafka-server-stop.sh


# === Si no arranca ===
# Java antiguo:              java -version
# Carpeta sin formatear:     bin/kafka-server-start.sh config/server.properties
#                            (se para con "No readable meta.properties files found")
# Puerto 9092 ocupado:       lsof -i :9092   (en Linux: sudo ss -ltnp)
#                            bin/kafka-server-start.sh config/server.properties 2>&1 | grep -m 1 "Address already in use"
