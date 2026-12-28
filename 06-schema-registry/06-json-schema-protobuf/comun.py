from datetime import datetime
from decimal import Decimal
from pathlib import Path

from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.schema_registry.json_schema import JSONSerializer
from confluent_kafka.schema_registry.protobuf import ProtobufSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from google.protobuf.json_format import ParseDict

import pedido_pb2

registro = SchemaRegistryClient({"url": "http://localhost:8081"})
avro = AvroSerializer(registro, Path("pedido.avsc").read_text(encoding="utf-8"))
texto_json = Path("pedido.schema.json").read_text(encoding="utf-8")
json_schema = JSONSerializer(texto_json, registro)
protobuf = ProtobufSerializer(pedido_pb2.Pedido, registro)


def a_avro(pedido):
    lineas = [{**linea, "precio": Decimal(linea["precio"]),
               "descuento": Decimal(linea["descuento"])} for linea in pedido["lineas"]]
    return {**pedido, "fecha": datetime.fromisoformat(pedido["fecha"]),
            "total": Decimal(pedido["total"]), "lineas": lineas}


def serializar(formato, pedido):
    contexto = SerializationContext(f"pedidos-{formato}", MessageField.VALUE)
    if formato == "avro":
        return avro(a_avro(pedido), contexto)
    if formato == "json":
        return json_schema(pedido, contexto)
    return protobuf(ParseDict(pedido, pedido_pb2.Pedido()), contexto)
