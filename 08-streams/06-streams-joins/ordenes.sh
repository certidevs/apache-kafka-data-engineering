#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Necesita Maven y un JDK reciente: la versión mínima está en pom.xml

# === El catálogo como tabla ===
docker compose down -v
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic productos --partitions 1 --config cleanup.policy=compact
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic lineas --partitions 3
docker compose exec kafka bash -c "tail -n +2 /datos/productos.csv | cut -d, -f1,3 | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic productos --reader-property parse.key=true --reader-property key.separator=,"
docker compose exec kafka bash -c "tail -n +2 /datos/lineas_pedido.csv | cut -d, -f3- | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic lineas --reader-property parse.key=true --reader-property key.separator=,"

# Falla a propósito: los dos topics no tienen las mismas particiones
# Con la aplicación en marcha: Intro muestra el resultado y salir la cierra
mvn -q compile exec:exec "-Dmain=brujula.Categorias"

# === Cuando las particiones no coinciden ===
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic "productos|lineas"
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic productos --partitions 3 --config cleanup.policy=compact
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic lineas --partitions 3
# Primero el catálogo y después las líneas
docker compose exec kafka bash -c "tail -n +2 /datos/productos.csv | cut -d, -f1,3 | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic productos --reader-property parse.key=true --reader-property key.separator=,"
docker compose exec kafka bash -c "tail -n +2 /datos/lineas_pedido.csv | cut -d, -f3- | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic lineas --reader-property parse.key=true --reader-property key.separator=,"
mvn -q compile exec:exec "-Dmain=brujula.Categorias"
# La misma cuenta con una GlobalKTable
mvn -q compile exec:exec "-Dmain=brujula.CategoriasGlobal"

# === El producto que llega tarde ===
docker compose exec kafka bash -c "echo 137,1,25.0,0.0 | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic lineas --reader-property parse.key=true --reader-property key.separator=,"
docker compose exec kafka bash -c "echo 137,Electrónica | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic productos --reader-property parse.key=true --reader-property key.separator=,"
docker compose exec kafka bash -c "echo 137,2,25.0,0.0 | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic lineas --reader-property parse.key=true --reader-property key.separator=,"

# === El pedido y su pago ===
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic pedidos-nuevos
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic pagos
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic pedidos-nuevos --reader-property parse.key=true --reader-property 'key.separator=|' <<'FIN'
90001|{"fecha": "2026-01-02T10:00:00+01:00"}
90002|{"fecha": "2026-01-02T10:30:00+01:00"}
FIN

docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic pagos --reader-property parse.key=true --reader-property 'key.separator=|' <<'FIN'
90001|{"fecha": "2026-01-02T10:20:00+01:00"}
90002|{"fecha": "2026-01-02T12:00:00+01:00"}
FIN

mvn -q compile exec:exec "-Dmain=brujula.Pagos"   # córtalo con Ctrl+C
