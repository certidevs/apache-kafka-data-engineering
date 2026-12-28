#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Necesita Maven y un JDK reciente: la versión mínima está en pom.xml

# === Los avisos ===
docker compose down -v      # borra el broker anterior y sus topics
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic avisos --partitions 1
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic avisos <<'FIN'
preparar 50001
preparar 50002
preparar 50003 sin-stock
preparar 50004
preparar 50005 direccion-mal
preparar 50006
preparar 50007
preparar 50008
preparar 50009
preparar 50010
preparar 50011
preparar 50012
FIN

# === Con un grupo normal, tres se quedan mirando ===
mvn -q compile dependency:copy-dependencies
java -cp "target/classes:target/dependency/*" brujula.Almacen grupo

# === Un share group: todos sacan de la misma cola ===
java -cp "target/classes:target/dependency/*" brujula.Almacen share
docker compose exec kafka /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server localhost:9092 --alter \
  --entity-type groups --entity-name almacen-tareas \
  --add-config share.auto.offset.reset=earliest
java -cp "target/classes:target/dependency/*" brujula.Almacen share

# === La cola de fallidos ===
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic dlq.avisos --partitions 1 \
  --config errors.deadletterqueue.group.enable=true
docker compose exec kafka /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server localhost:9092 --alter \
  --entity-type groups --entity-name almacen-tareas \
  --add-config errors.deadletterqueue.topic.name=dlq.avisos
docker compose exec kafka /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server localhost:9092 --alter \
  --entity-type groups --entity-name almacen-tareas \
  --add-config errors.deadletterqueue.copy.record.enable=true
docker compose exec kafka /opt/kafka/bin/kafka-share-groups.sh \
  --bootstrap-server localhost:9092 --reset-offsets --group almacen-tareas --topic avisos \
  --to-earliest --execute
java -cp "target/classes:target/dependency/*" brujula.Almacen share
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic dlq.avisos --from-beginning --max-messages 2 \
  --formatter-property print.headers=true --command-property group.protocol=consumer
