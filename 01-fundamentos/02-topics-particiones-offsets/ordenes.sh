#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# === Cargar todos los pedidos ===
docker compose down -v
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic pedidos --partitions 3 --replication-factor 1

docker compose exec kafka sh -c '/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --reader-property parse.key=true \
  --reader-property key.separator=\| < /datos/pedidos.txt'

# === Partición, offset y clave en pantalla ===
docker compose exec kafka sh -c '/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --partition 0 --offset 0 \
  --max-messages 3 --formatter-property print.partition=true \
  --formatter-property print.offset=true --formatter-property print.key=true |
  cut -c1-100'

# === Los pedidos de un cliente van juntos y en orden ===
docker compose exec kafka sh -c '/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --from-beginning --max-messages 6273 \
  --command-property group.protocol=consumer --formatter-property print.partition=true \
  --formatter-property print.offset=true --formatter-property print.key=true 2>/dev/null |
  grep -E "cliente_id.: (8|3)," | cut -c1-100'

# === Añadir una partición cambia de sitio a un cliente ===
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --alter --topic pedidos --partitions 4

docker compose exec kafka sh -c 'grep "^8|" /datos/pedidos.txt | tail -n 1 |
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic pedidos --reader-property parse.key=true --reader-property key.separator=\|'

docker compose exec kafka sh -c '/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --from-beginning --max-messages 6274 \
  --command-property group.protocol=consumer --formatter-property print.partition=true \
  --formatter-property print.offset=true --formatter-property print.key=true 2>/dev/null |
  grep -E "cliente_id.: 8," | cut -c1-100'

# === Cuánto tiempo se guardan ===
docker compose exec kafka /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server localhost:9092 --describe --entity-type topics \
  --entity-name pedidos --all |
  grep -E "^  (retention\.|cleanup\.policy)"
