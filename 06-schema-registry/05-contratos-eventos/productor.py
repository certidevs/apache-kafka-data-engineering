from datetime import datetime
from decimal import Decimal
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient, SchemaRegistryError
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

registro = SchemaRegistryClient({"url": "http://localhost:8081"})
serializar = AvroSerializer(
    registro,
    Path("esquemas/pedidos-value.avsc").read_text(encoding="utf-8"),
    conf={"auto.register.schemas": False},
)
lineas = [{"producto_id": 131, "unidades": 1,
           "precio": Decimal("46.50"), "descuento": Decimal("0.00")},
          {"producto_id": 135, "unidades": 1,
           "precio": Decimal("13.50"), "descuento": Decimal("0.00")}]
pedido = {"pedido_id": 50001, "cliente_id": 24, "canal": "Tienda", "estado": "Entregado",
          "fecha": datetime.fromisoformat("2024-01-01T09:53:00+01:00"),
          "lineas": lineas, "total": Decimal("60.00")}
try:
    valor = serializar(pedido, SerializationContext("pedidos", MessageField.VALUE))
except SchemaRegistryError as error:
    print(f"No se envía. Código {error.error_code}: {error.error_message}")
else:
    productor = Producer({"bootstrap.servers": "localhost:9092",
                          "broker.address.family": "v4"})
    productor.produce("pedidos", key="24", value=valor)
    productor.flush()
    print("Enviado con el identificador", int.from_bytes(valor[1:5], "big"))
