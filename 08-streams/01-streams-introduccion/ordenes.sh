#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Necesita Maven y un JDK reciente: la versión mínima está en pom.xml

# === Preparar el proyecto ===
docker compose down -v
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic pedidos --partitions 3
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic pedidos-entregados --partitions 3
docker compose exec kafka bash -c "/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic pedidos --reader-property parse.key=true --reader-property 'key.separator=|' < /datos/pedidos.txt"

# === La aplicación ===
# Se queda en marcha: córtalo con Ctrl+C
mvn -q compile exec:exec "-Dmain=brujula.Entregados"

# === Dos copias a la vez ===
mvn -q compile exec:exec "-Dmain=brujula.Entregados" < /dev/null > copia-a.log &

sleep 30   # hasta que copia-a.log diga En marcha
mvn -q exec:exec "-Dmain=brujula.Entregados" < /dev/null > copia-b.log &

sleep 20
tail -n 1 copia-a.log copia-b.log
kill %1 %2   # para las dos copias

# === Qué decide el application.id ===
# Se queda en marcha: córtalo con Ctrl+C
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic pedidos-devueltos --partitions 3
mvn -q compile exec:exec "-Dmain=brujula.Devueltos"

docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic pedidos-devueltos
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group brujula-entregados
