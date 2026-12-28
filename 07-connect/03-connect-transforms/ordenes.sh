#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Para antes los demás laboratorios: este usa los puertos 9092 y 8083
# En Windows, con Git Bash: export MSYS_NO_PATHCONV=1
docker compose up -d --wait

# === El laboratorio ===
curl -s -X PUT -H "Content-Type: application/json" --data "@tienda.json" \
  localhost:8083/connectors/tienda/config
sleep 10

# Cada paso es la configuración completa del conector: el PUT sustituye a la anterior
aplicar() {
  curl -s -X PUT -H "Content-Type: application/json" --data "@$1" \
    localhost:8083/connectors/tienda/config; echo
  sleep 10
}

leer() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 --topic "$1" --from-beginning --max-messages "$2" \
    --command-property group.protocol=consumer --formatter-property print.key=true
}
cuantos() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server localhost:9092 --topic "$1"
}

# === Un filtro con predicado ===
aplicar pasos/1-filtro.json
cuantos tienda.public.pedidos
docker compose exec postgres psql -U postgres -d tienda \
  -c "DELETE FROM pedidos WHERE pedido_id = 56271"
cuantos tienda.public.pedidos
leer tienda.public.pedidos 5 | tail -n 1 | grep -o '"op":"."'

# === Aplanar el evento ===
aplicar pasos/2-plano.json
docker compose exec postgres psql -U postgres -d tienda \
  -c "UPDATE pedidos SET estado = 'Enviado' WHERE pedido_id = 56272"
leer tienda.public.pedidos 6 | tail -n 1

# === Quitar, renombrar y cambiar de topic ===
aplicar pasos/3-retoques.json
docker compose exec postgres psql -U postgres -d tienda \
  -c "UPDATE pedidos SET estado = 'Enviado' WHERE pedido_id = 56273"
leer analisis.pedidos 1

# === El orden importa ===
aplicar pasos/4-mal-orden.json
docker compose exec postgres psql -U postgres -d tienda \
  -c "UPDATE pedidos SET estado = 'Entregado' WHERE pedido_id = 56272"
leer analisis.pedidos 2 | tail -n 1

# === Los borrados al aplanar ===
aplicar pasos/3-retoques.json
docker compose exec postgres psql -U postgres -d tienda \
  -c "DELETE FROM pedidos WHERE pedido_id = 56272"
sleep 5
aplicar pasos/5-rewrite.json
docker compose exec postgres psql -U postgres -d tienda \
  -c "DELETE FROM pedidos WHERE pedido_id = 56273"
sleep 5
aplicar pasos/6-drop.json
cuantos analisis.pedidos
docker compose exec postgres psql -U postgres -d tienda \
  -c "DELETE FROM pedidos WHERE pedido_id = 56274"
cuantos analisis.pedidos
leer analisis.pedidos 4 | tail -n 2
