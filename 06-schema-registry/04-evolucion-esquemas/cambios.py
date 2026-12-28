import copy
import json

from confluent_kafka.schema_registry import Schema, SchemaRegistryClient

registro = SchemaRegistryClient({"url": "http://localhost:8081"})
with open("pedido.avsc", encoding="utf-8") as fichero:
    PEDIDO = json.load(fichero)


def cambiado(cambio):
    nuevo = copy.deepcopy(PEDIDO)
    campos = {campo["name"]: campo for campo in nuevo["fields"]}
    cambio(nuevo["fields"], campos)
    return nuevo


def esquema(diccionario):
    return Schema(json.dumps(diccionario), "AVRO")


CAMBIOS = {
    "cupon": lambda lista, c: lista.append(
        {"name": "cupon", "type": ["null", "string"], "default": None}),
    "moneda": lambda lista, c: lista.append({"name": "moneda", "type": "string"}),
    "sin-estado": lambda lista, c: lista.remove(c["estado"]),
    "importe": lambda lista, c: c["total"].update(name="importe"),
    "con-alias": lambda lista, c: c["total"].update(name="importe", aliases=["total"]),
    "long": lambda lista, c: c["pedido_id"].update(type="long"),
    "telefono": lambda lista, c: c["canal"]["type"]["symbols"].append("Telefono"),
    "sin-tienda": lambda lista, c: c["canal"]["type"]["symbols"].remove("Tienda"),
}
