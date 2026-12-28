"""Práctica 3 · Qué hay en los primeros bytes

Los serializadores de Schema Registry ponen delante de cada mensaje un byte 0 y el
identificador del esquema en 4 bytes (entero sin signo, de mayor a menor peso). Detrás
va el dato. Si en el mismo topic se mezclan formatos, conviene saber qué es cada cosa.

1. clasificar(valor) devuelve (tipo, identificador, cuerpo):
   - ("vacio", None, b"") si no hay valor o está vacío.
   - ("registro", id, resto) si empieza por el byte 0 y tiene al menos 5 bytes.
   - ("json", None, valor) si es un objeto o una lista JSON válidos.
   - ("otro", None, valor) en cualquier otro caso.
2. por_esquema(valores) devuelve {identificador: cuántos mensajes} de los de tipo registro.

No necesitas Kafka. Ejecuta:  uv run python 06-schema-registry/practicas/soluciones/practica_3_resuelta.py
"""
import io
import json
import sys

import fastavro

ESQUEMA = fastavro.parse_schema({"type": "record", "name": "Aviso", "fields": [{"name": "texto", "type": "string"}]})


def clasificar(valor):
    if not valor:
        return "vacio", None, b""
    if valor[0] == 0 and len(valor) >= 5:
        return "registro", int.from_bytes(valor[1:5], "big"), valor[5:]
    if valor.lstrip()[:1] in (b"{", b"["):
        try:
            json.loads(valor)
        except ValueError:
            pass
        else:
            return "json", None, valor
    return "otro", None, valor


def por_esquema(valores):
    cuenta = {}
    for valor in valores:
        tipo, identificador, _ = clasificar(valor)
        if tipo == "registro":
            cuenta[identificador] = cuenta.get(identificador, 0) + 1
    return cuenta


def con_cabecera(identificador, texto):
    bytes_ = io.BytesIO()
    fastavro.schemaless_writer(bytes_, ESQUEMA, {"texto": texto})
    return b"\x00" + identificador.to_bytes(4, "big") + bytes_.getvalue()


def comprobar():
    mensaje = con_cabecera(7, "hola")
    tipo, identificador, cuerpo = clasificar(mensaje)
    assert (tipo, identificador) == ("registro", 7), f"sale {tipo} {identificador}"
    assert fastavro.schemaless_reader(io.BytesIO(cuerpo), ESQUEMA, None) == {"texto": "hola"}, (
        "el cuerpo es el dato, sin la cabecera")
    assert clasificar(con_cabecera(300000, "x"))[1] == 300000, "el identificador ocupa 4 bytes"
    assert clasificar(None) == ("vacio", None, b"") == clasificar(b""), "sin valor o vacío"
    assert clasificar(b'  {"a": 1}') == ("json", None, b'  {"a": 1}'), "JSON con espacios delante"
    assert clasificar(b"[1, 2]")[0] == "json", "una lista también es JSON"
    for otro in (b"{a medias", b"42", b"hola", b"\x00\x00\x01"):
        assert clasificar(otro) == ("otro", None, otro), f"{otro!r} es de tipo otro"
    valores = [con_cabecera(1, "a"), con_cabecera(2, "b"), b"{}", None, con_cabecera(1, "c")]
    assert por_esquema(valores) == {1: 2, 2: 1}, f"sale {por_esquema(valores)}"


if __name__ == "__main__":
    try:
        comprobar()
    except NotImplementedError as error:
        sys.exit(f"Sin resolver: {error}")
    except (AssertionError, ValueError, TypeError) as error:
        sys.exit(f"No pasa: {error}")
    print("Práctica superada")
