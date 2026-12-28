#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# === Preparar los datos ===
docker compose down -v
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic pedidos --partitions 3
docker compose exec kafka bash -c "/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --reader-property parse.key=true \
  --reader-property 'key.separator=|' < /datos/pedidos.txt"
docker compose exec kafka bash -c "/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --group almacen \
  --from-beginning --max-messages 2000 > /dev/null"

# === ¿Qué topics hay? ===
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic pedidos

# === ¿Cuántos mensajes hay? ===
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic pedidos
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic pedidos --time earliest

# === ¿Qué lleva este topic? ===
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --partition 0 --offset 2468 \
  --max-messages 2 --formatter-property print.key=true \
  --formatter-property print.partition=true --formatter-property print.offset=true

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --partition 0 --offset 2468 \
  --timeout-ms 5000

# === ¿Cómo envío un mensaje de prueba? ===
# Escribe líneas clave:valor y termina con Ctrl+D
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic pruebas
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic pruebas \
  --reader-property parse.key=true --reader-property key.separator=:

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic pruebas --from-beginning \
  --max-messages 1 --formatter-property print.key=true

# === ¿Quién lo lee y cuánto le falta? ===
docker compose exec kafka /opt/kafka/bin/kafka-groups.sh \
  --bootstrap-server localhost:9092 --list
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group almacen

# === ¿Dónde está el pedido que falta? ===
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --from-beginning \
  --max-messages 6273 --formatter-property print.partition=true \
  --formatter-property print.offset=true | grep '"pedido_id": 56273,'

# === ¿Cómo cambio la retención? ===
docker compose exec kafka /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server localhost:9092 --entity-type topics --entity-name pedidos \
  --alter --add-config retention.ms=86400000
docker compose exec kafka /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server localhost:9092 --entity-type topics --entity-name pedidos \
  --describe
