"""Práctica 1 · El contrato de una devolución

Escribe ESQUEMA, el esquema Avro de una devolución: record Devolucion en el namespace
es.brujula, con estos campos y en este orden:

- devolucion_id y pedido_id: int.
- fecha: long con logicalType timestamp-millis.
- motivo: enumerado MotivoDevolucion con los símbolos Roto, Talla, NoLlega y Otro.
- lineas: array de records Linea con producto_id (int) y unidades (int).
- importe: bytes con logicalType decimal, 10 cifras y 2 decimales.
- comentario: texto opcional; si no llega, vale null.

No necesitas Kafka ni el registro.
Ejecuta:  uv run python 06-schema-registry/practicas/soluciones/practica_1_resuelta.py
"""
import io
import sys
from datetime import datetime, timezone
from decimal import Decimal

import fastavro

ESQUEMA = {
    "type": "record",
    "name": "Devolucion",
    "namespace": "es.brujula",
    "fields": [
        {"name": "devolucion_id", "type": "int"},
        {"name": "pedido_id", "type": "int"},
        {"name": "fecha", "type": {"type": "long", "logicalType": "timestamp-millis"}},
        {"name": "motivo", "type": {"type": "enum", "name": "MotivoDevolucion",
                                    "symbols": ["Roto", "Talla", "NoLlega", "Otro"]}},
        {"name": "lineas", "type": {"type": "array", "items": {
            "type": "record", "name": "Linea", "fields": [
                {"name": "producto_id", "type": "int"},
                {"name": "unidades", "type": "int"},
            ]}}},
        {"name": "importe", "type": {"type": "bytes", "logicalType": "decimal",
                                     "precision": 10, "scale": 2}},
        {"name": "comentario", "type": ["null", "string"], "default": None},
    ],
}

FECHA = datetime(2026, 3, 5, 10, 30, tzinfo=timezone.utc)
DEVOLUCION = {"devolucion_id": 1, "pedido_id": 1077, "fecha": FECHA, "motivo": "Talla",
              "lineas": [{"producto_id": 12, "unidades": 2}], "importe": Decimal("27.00")}


def ida_y_vuelta(esquema, dato):
    bytes_ = io.BytesIO()
    fastavro.schemaless_writer(bytes_, esquema, dato)
    bytes_.seek(0)
    return fastavro.schemaless_reader(bytes_, esquema, None)


def rechaza(esquema, dato):
    try:
        ida_y_vuelta(esquema, dato)
    except (ValueError, TypeError, KeyError):
        return True
    return False


def comprobar():
    if ESQUEMA is None:
        raise NotImplementedError("completa ESQUEMA")
    esquema = fastavro.parse_schema(ESQUEMA)
    assert esquema["name"] == "es.brujula.Devolucion", "se llama Devolucion, en es.brujula"
    nombres = [campo["name"] for campo in ESQUEMA["fields"]]
    assert nombres == ["devolucion_id", "pedido_id", "fecha", "motivo", "lineas", "importe",
                       "comentario"], f"campos: {nombres}"
    campos = {campo["name"]: campo for campo in ESQUEMA["fields"]}
    for nombre in ("devolucion_id", "pedido_id"):
        assert campos[nombre]["type"] in ("int", {"type": "int"}), f"{nombre} es int"
    fecha = campos["fecha"]["type"]
    assert isinstance(fecha, dict) and fecha.get("logicalType") == "timestamp-millis", "fecha: timestamp-millis"
    motivo = campos["motivo"]["type"]
    assert motivo.get("type") == "enum" and motivo.get("symbols") == ["Roto", "Talla", "NoLlega", "Otro"], (
        "motivo es un enumerado con los cuatro símbolos")
    importe = campos["importe"]["type"]
    assert (importe.get("logicalType"), importe.get("precision"), importe.get("scale")) == ("decimal", 10, 2), (
        "importe: decimal con precisión 10 y escala 2")

    leida = ida_y_vuelta(esquema, DEVOLUCION)
    assert leida["comentario"] is None, "sin comentario, se lee null"
    assert leida["importe"] == Decimal("27.00") and leida["fecha"] == FECHA, "revisa importe y fecha"
    con_texto = ida_y_vuelta(esquema, DEVOLUCION | {"comentario": "Llega manchado"})
    assert con_texto["comentario"] == "Llega manchado", "el comentario se conserva"
    assert rechaza(esquema, DEVOLUCION | {"motivo": "Capricho"}), "un motivo fuera de la lista se rechaza"
    assert rechaza(esquema, DEVOLUCION | {"lineas": [{"producto_id": 12}]}), "cada línea lleva sus unidades"


if __name__ == "__main__":
    try:
        comprobar()
    except NotImplementedError as error:
        sys.exit(f"Sin resolver: {error}")
    except (AssertionError, KeyError, AttributeError, ValueError, fastavro.schema.SchemaParseException) as error:
        sys.exit(f"No pasa: {error}")
    print("Práctica superada")
