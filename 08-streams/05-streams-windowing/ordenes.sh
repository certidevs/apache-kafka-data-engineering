#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Necesita Maven y un JDK reciente: la versión mínima está en pom.xml

# === La hora del pedido ===
docker compose down -v
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ventas --partitions 1
docker compose exec kafka bash -c "grep 2025-12- /datos/pedidos.txt | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic ventas --reader-property parse.key=true --reader-property 'key.separator=|'"

docker compose exec kafka bash -c "/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic ventas --from-beginning --max-messages 1 --formatter-property print.timestamp=true 2>/dev/null | tr '\t' '\n'"

# Con la aplicación en marcha: Intro muestra el resultado y salir la cierra
mvn -q compile exec:exec "-Dmain=brujula.VentasPorHora"

# Otras ventanas: antes de enviar pedidos con retraso, para que las sumas salgan limpias
# (en cada una: Intro muestra las ventanas y salir la cierra)
for v in saltarina sesion dia; do
  VENTANA=$v mvn -q compile exec:exec "-Dmain=brujula.OtrasVentanas"
done

# === Pedidos que llegan tarde ===
# Con VentasPorHora todavía en marcha en otra terminal
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic ventas <<'FIN'
{"fecha": "2025-12-31T22:50:00+01:00", "estado": "Entregado", "total": "100.00"}
{"fecha": "2025-12-31T18:30:00+01:00", "estado": "Entregado", "total": "100.00"}
FIN
# Pulsa Intro en la aplicación y envía después un pedido de enero
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic ventas <<'FIN'
{"fecha": "2026-01-01T01:10:00+01:00", "estado": "Entregado", "total": "50.00"}
FIN
