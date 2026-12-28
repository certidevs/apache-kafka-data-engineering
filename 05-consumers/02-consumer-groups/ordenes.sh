#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Necesita Maven y un JDK reciente: la versión mínima está en pom.xml

# === Los pedidos y el proyecto ===
docker compose down -v      # borra el broker anterior y sus topics
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic pedidos --partitions 3
docker compose exec kafka sh -c '/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --reader-property parse.key=true \
  --reader-property "key.separator=|" < /datos/pedidos.txt'

# === Un miembro del grupo ===
# Se queda leyendo: córtalo con Ctrl+C
# Para ver el reparto, arráncalo en varias terminales cambiando c1 por c2, c3 y c4
mvn -q compile dependency:copy-dependencies
java -cp "target/classes:target/dependency/*" brujula.Miembro almacen c1

# === Tres particiones, cuatro consumidores ===
# Con los miembros todavía en marcha, desde otra terminal
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group almacen --members

# === Dos grupos leen lo mismo ===
# Cada miembro, en su terminal
java -cp "target/classes:target/dependency/*" brujula.Miembro almacen c1
PAUSA_MS=100 java -cp "target/classes:target/dependency/*" brujula.Miembro analitica a1

docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --all-groups | cut -c1-90

# === El retraso ===
# Cada programa, en su terminal; el de Tienda sigue enviando hasta que lo pares
mvn -q compile
PAUSA_MS=25 java -cp "target/classes:target/dependency/*" brujula.Miembro almacen c1
java -cp "target/classes:target/dependency/*" brujula.Tienda

docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group almacen | cut -c1-90
sleep 10
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group almacen | cut -c1-90

# === Volver a leer desde una fecha ===
DESDE=$(docker compose exec -T kafka date -u +%Y-%m-%dT%H:%M:%S.000)
echo $DESDE   # la hora de ahora, en UTC
head -500 datos/pedidos.txt |
  docker compose exec -T kafka sh -c '/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --reader-property parse.key=true \
  --reader-property "key.separator=|"'

# Se queda leyendo: córtalo con Ctrl+C
java -cp "target/classes:target/dependency/*" brujula.Miembro almacen c1

# Con c1 todavía en marcha la orden se niega: es lo esperado
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --group almacen --topic pedidos \
  --reset-offsets --to-datetime "$DESDE" --execute

# Para c1 antes de seguir
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --group almacen --topic pedidos \
  --reset-offsets --to-datetime "$DESDE" --dry-run

docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --group almacen --topic pedidos \
  --reset-offsets --to-datetime "$DESDE" --execute
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group almacen | cut -c1-90
