import json

from confluent_kafka import Producer

productor = Producer({"bootstrap.servers": "localhost:9092", "broker.address.family": "v4"})
pedido = {"pedido_id": 99999, "cliente_id": 7, "fecha": "2026-01-02T10:00:00+01:00",
          "canal": "Web", "estado": "Entregado", "total": "-5.00"}
productor.produce("pedidos", key="7", value=json.dumps(pedido))
productor.flush(10)
