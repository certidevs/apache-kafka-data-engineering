#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Para empezar de cero (borra los topics): docker compose down -v

# === Arrancar Kafka en tu equipo ===
docker compose up -d --wait

docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic pedidos --partitions 3 --replication-factor 1

# === Escribir tres pedidos ===
docker compose exec kafka sh -c 'head -n 3 /datos/pedidos.txt |
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic pedidos --reader-property parse.key=true --reader-property key.separator=\|'

# === Leer los mismos pedidos dos veces ===
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --from-beginning --max-messages 3 \
  --command-property group.protocol=consumer --formatter-property print.key=true

# === Un grupo para cada parte de la tienda ===
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --group almacen --from-beginning \
  --command-property group.protocol=consumer --max-messages 3

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --group facturacion --from-beginning \
  --command-property group.protocol=consumer --max-messages 2

docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group almacen --group facturacion

# === Un lector parado no pierde pedidos ===
docker compose exec kafka sh -c 'head -n 5 /datos/pedidos.txt | tail -n 2 |
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic pedidos --reader-property parse.key=true --reader-property key.separator=\|'

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --group almacen --max-messages 2 \
  --command-property group.protocol=consumer --formatter-property print.key=true

docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group facturacion

# === El fallo: leer y no ver nada ===
# Se queda esperando mensajes nuevos: córtalo con Ctrl+C
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic pedidos \
  --command-property group.protocol=consumer
