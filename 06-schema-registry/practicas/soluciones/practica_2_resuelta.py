"""Práctica 2 · Arregla la versión 2 del pedido

Hay miles de pedidos escritos con V1 en el topic. Los consumidores van a pasar a V2, así que
V2 tiene que poder leerlos (compatibilidad BACKWARD). V2 hace tres cosas que se quieren
conservar y una que no:

- El campo canal pasa a llamarse origen.
- Se añade prioridad. Los pedidos antiguos se leen con prioridad "normal".
- Se añade el origen Telefono.
- Por el camino se ha perdido el origen Tienda.

Corrige V2 sin deshacer los tres primeros cambios. No necesitas Kafka ni el registro:
fastavro resuelve los esquemas igual que un consumidor.
Ejecuta:  uv run python 06-schema-registry/practicas/soluciones/practica_2_resuelta.py
"""
import io
import sys

import fastavro

V1 = {"type": "record", "name": "Pedido", "namespace": "es.brujula", "fields": [
    {"name": "pedido_id", "type": "int"},
    {"name": "canal", "type": {"type": "enum", "name": "Canal",
                               "symbols": ["Web", "App", "Tienda"]}},
    {"name": "estado", "type": "string"},
]}

V2 = {"type": "record", "name": "Pedido", "namespace": "es.brujula", "fields": [
    {"name": "pedido_id", "type": "int"},
    {"name": "origen", "aliases": ["canal"],
     "type": {"type": "enum", "name": "Canal", "symbols": ["Web", "App", "Tienda", "Telefono"]}},
    {"name": "estado", "type": "string"},
    {"name": "prioridad", "type": "string", "default": "normal"},
]}


def leer_con(escrito, lector, dato):
    bytes_ = io.BytesIO()
    fastavro.schemaless_writer(bytes_, fastavro.parse_schema(escrito), dato)
    bytes_.seek(0)
    return fastavro.schemaless_reader(bytes_, fastavro.parse_schema(escrito), fastavro.parse_schema(lector))


def comprobar():
    for numero, canal in enumerate(["Web", "App", "Tienda"], start=1):
        antiguo = {"pedido_id": numero, "canal": canal, "estado": "pagado"}
        leido = leer_con(V1, V2, antiguo)
        esperado = {"pedido_id": numero, "origen": canal, "estado": "pagado", "prioridad": "normal"}
        assert leido == esperado, f"al leer un pedido antiguo sale {leido}"
    nuevo = {"pedido_id": 9, "origen": "Telefono", "estado": "nuevo", "prioridad": "alta"}
    assert leer_con(V2, V2, nuevo) == nuevo, "V2 tiene que admitir Telefono y la prioridad"


if __name__ == "__main__":
    try:
        comprobar()
    except (AssertionError, ValueError, fastavro.schema.SchemaParseException,
            fastavro.read.SchemaResolutionError) as error:
        sys.exit(f"No pasa: {error}")
    print("Práctica superada")
