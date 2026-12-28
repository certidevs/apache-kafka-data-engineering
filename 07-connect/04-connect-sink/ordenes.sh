#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Para antes los demás laboratorios: este usa los puertos 9092 y 8083
# En Windows, con Git Bash: export MSYS_NO_PATHCONV=1
docker compose up -d --wait

# === La tienda y la base de análisis ===
origen() { docker compose exec postgres psql -U postgres -d tienda -c "$1"; }
analisis() { docker compose exec analisis psql -U postgres -d analisis -c "$1"; }

# === JSON sin esquema no entra ===
# El destino cae a propósito: JSON sin esquema no sirve para un sink JDBC
for n in origen destino; do
  curl -s -X PUT -H "Content-Type: application/json" --data "@$n.json" \
    localhost:8083/connectors/$n/config; echo
done
sleep 70
curl -s localhost:8083/connectors/destino/status | grep -o '"state":"[A-Z]*"'
curl -s localhost:8083/connectors/destino/status | grep -o 'Configured[^\]*'

# Con esquema en cada mensaje y un topic nuevo
for n in origen destino; do
  curl -s -X PUT -H "Content-Type: application/json" --data "@$n-esquema.json" \
    localhost:8083/connectors/$n/config; echo
done
sleep 70
analisis "SELECT * FROM pedidos ORDER BY pedido_id"

# === Cambios y borrados ===
# batch.size 1 escribe cada registro en cuanto llega (solo para verlo)
curl -s -X PUT -H "Content-Type: application/json" --data "@destino-inmediato.json" \
  localhost:8083/connectors/destino/config; echo
origen "UPDATE pedidos SET estado = 'Devuelto' WHERE pedido_id = 56272"
origen "DELETE FROM pedidos WHERE pedido_id = 56273"

sleep 20
analisis "SELECT pedido_id, estado, total FROM pedidos ORDER BY pedido_id"

# === Releer todo sin duplicar ===
curl -s -X PUT localhost:8083/connectors/destino/stop
analisis "DELETE FROM pedidos WHERE pedido_id = 56271"
curl -s -X DELETE localhost:8083/connectors/destino/offsets; echo
curl -s -X PUT localhost:8083/connectors/destino/resume
sleep 70
analisis "SELECT count(*), sum(total) FROM pedidos"
origen "SELECT count(*), sum(total) FROM pedidos"

# === Una columna nueva ===
origen "ALTER TABLE pedidos ADD COLUMN ciudad text"
origen "UPDATE pedidos SET ciudad = 'Sevilla' WHERE pedido_id = 56271"
sleep 20
analisis "SELECT pedido_id, estado, ciudad FROM pedidos ORDER BY pedido_id"
