import json
from pathlib import Path

from confluent_kafka.schema_registry import Schema

from comun import registro, texto_json

proto = Path("pedido.proto").read_text(encoding="utf-8")
cerrado = json.loads(texto_json)
abierto = {k: v for k, v in cerrado.items() if k != "additionalProperties"}
registro.register_schema("abierto-value", Schema(json.dumps(abierto), "JSON"))


def con_cupon(esquema):
    campos = {**esquema["properties"], "cupon": {"type": "string"}}
    return json.dumps({**esquema, "properties": campos})


def cambiado(antes, despues):
    return proto.replace(antes, despues)


JSON = "pedidos-json-value"
PROTO = "pedidos-proto-value"
CASOS = [
    ("JSON cerrado, campo nuevo", JSON, "JSON", con_cupon(cerrado)),
    ("JSON abierto, campo nuevo", "abierto-value", "JSON", con_cupon(abierto)),
    ("Protobuf, campo nuevo", PROTO, "PROTOBUF",
     cambiado("total = 7;", "total = 7;\n  string cupon = 8;")),
    ("Protobuf, total pasa a importe", PROTO, "PROTOBUF",
     cambiado("total = 7", "importe = 7")),
    ("Protobuf, total al número 9", PROTO, "PROTOBUF", cambiado("total = 7", "total = 9")),
    ("Protobuf, mensaje nuevo", PROTO, "PROTOBUF",
     proto + "\nmessage Cupon {\n  string codigo = 1;\n}\n"),
]

print(f"{'cambio':<32}{'BACKWARD':<10}{'FORWARD':<10}FULL")
for nombre, subject, tipo, texto in CASOS:
    fila = []
    for nivel in ("BACKWARD", "FORWARD", "FULL"):
        registro.set_compatibility(subject, nivel)
        sirve = registro.test_compatibility(subject, Schema(texto, tipo))
        fila.append("sí" if sirve else "NO")
    registro.set_compatibility(subject, "BACKWARD")
    print(f"{nombre:<32}{fila[0]:<10}{fila[1]:<10}{fila[2]}")
