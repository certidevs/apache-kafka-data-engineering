"""Práctica 1 · Qué le hacen tres transforms a un mensaje

Completa transformar(topic, valor, config). Lee config como la de un conector: la lista
"transforms" indica el orden y cada nombre tiene su "type". Imita estos tres:

- ReplaceField$Value: quita los campos de "exclude" y renombra con "renames" ("antiguo:nuevo"),
  las dos listas separadas por comas. "exclude" usa los nombres originales.
- InsertField$Value: añade el campo "static.field" con el valor "static.value".
- RegexRouter: si "regex" casa con el topic entero, lo cambia por "replacement" (con $1 para
  el primer grupo, como en Java).

Un mensaje borrado llega con valor None y no tiene campos que tocar. Devuelve (topic, valor)
sin modificar el diccionario que recibes. No necesitas Kafka.
Ejecuta:  uv run python 07-connect/practicas/soluciones/practica_1_resuelta.py
"""
import re
import sys

BASE = "org.apache.kafka.connect.transforms."
CONFIG = {
    "transforms": "limpiar,origen,ruta",
    "transforms.limpiar.type": BASE + "ReplaceField$Value",
    "transforms.limpiar.exclude": "notas,clave_interna",
    "transforms.limpiar.renames": "id:cliente_id,total:importe",
    "transforms.origen.type": BASE + "InsertField$Value",
    "transforms.origen.static.field": "origen",
    "transforms.origen.static.value": "crm",
    "transforms.ruta.type": BASE + "RegexRouter",
    "transforms.ruta.regex": "crm\\.public\\.(.*)",
    "transforms.ruta.replacement": "analisis.$1",
}


def transformar(topic, valor, config):
    for nombre in filter(None, config.get("transforms", "").split(",")):
        prefijo = f"transforms.{nombre}."
        opciones = {c[len(prefijo):]: v for c, v in config.items() if c.startswith(prefijo)}
        tipo = opciones["type"].removeprefix(BASE)
        if tipo == "RegexRouter":
            sustitucion = re.sub(r"\$(\d)", r"\\\1", opciones["replacement"])
            if casa := re.fullmatch(opciones["regex"], topic):
                topic = casa.expand(sustitucion)
        elif valor is None:
            continue
        elif tipo == "ReplaceField$Value":
            fuera = opciones.get("exclude", "").split(",")
            nombres = dict(par.split(":") for par in opciones.get("renames", "").split(",") if par)
            valor = {nombres.get(c, c): v for c, v in valor.items() if c not in fuera}
        elif tipo == "InsertField$Value":
            valor = valor | {opciones["static.field"]: opciones["static.value"]}
        else:
            raise ValueError(f"transform desconocido: {tipo}")
    return topic, valor


def comprobar():
    valor = {"id": 5, "ciudad": "Teruel", "notas": "llamar tarde", "clave_interna": "x9", "total": 20}
    copia = dict(valor)
    salida = transformar("crm.public.clientes", valor, CONFIG)
    assert salida == ("analisis.clientes", {"cliente_id": 5, "ciudad": "Teruel", "importe": 20, "origen": "crm"}), (
        f"sale {salida}")
    assert valor == copia, "no modifiques el mensaje que recibes"
    assert transformar("crm.public.clientes", None, CONFIG) == ("analisis.clientes", None), (
        "un borrado solo cambia de topic")
    for otro in ("crm.otro.clientes", "x.crm.public.clientes"):
        assert transformar(otro, {}, CONFIG)[0] == otro, f"{otro} no casa entero: no se toca"
    assert transformar("t", {"a": 1}, {}) == ("t", {"a": 1}), "sin transforms no cambia nada"

    orden = CONFIG | {"transforms.limpiar.exclude": "ciudad",
                      "transforms.limpiar.renames": "origen:fuente"}
    despues = transformar("t", {"ciudad": "Soria"}, orden | {"transforms": "origen,limpiar"})
    assert despues == ("t", {"fuente": "crm"}), f"primero insertar y luego renombrar da {despues}"
    antes = transformar("t", {"ciudad": "Soria"}, orden | {"transforms": "limpiar,origen"})
    assert antes == ("t", {"origen": "crm"}), f"al revés no hay nada que renombrar, sale {antes}"
    intercambio = {"transforms": "l", "transforms.l.type": BASE + "ReplaceField$Value",
                   "transforms.l.renames": "a:b", "transforms.l.exclude": "b"}
    assert transformar("t", {"a": 1, "b": 2}, intercambio) == ("t", {"b": 1}), "exclude usa los nombres originales"


if __name__ == "__main__":
    try:
        comprobar()
    except NotImplementedError as error:
        sys.exit(f"Sin resolver: {error}")
    except (AssertionError, KeyError, ValueError, TypeError, re.error) as error:
        sys.exit(f"No pasa: {error}")
    print("Práctica superada")
