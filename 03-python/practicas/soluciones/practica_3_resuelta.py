"""Práctica 3 · Cargar en una base de datos sin perder ni duplicar

Completa cargar(). Lee pedidos en JSON hasta que poll() devuelva None, guarda cada uno en la
tabla pedidos y devuelve cuántos mensajes ha procesado.

- Un mismo pedido llega varias veces cuando cambia de estado: la fila se actualiza, no se repite.
- Confirma el offset solo cuando el dato ya esté guardado de verdad en la base de datos.
- Si algo falla, deja que el error salga, pero cierra el consumidor.

No necesitas Kafka: ConsumidorFalso se comporta como el Consumer de confluent_kafka.
Ejecuta:  uv run python 03-python/practicas/soluciones/practica_3_resuelta.py
"""
import json
import sqlite3
import sys
import tempfile
from pathlib import Path


class Mensaje:
    def __init__(self, offset, pedido):
        self._offset, self.pedido = offset, pedido

    def value(self):
        return json.dumps(self.pedido).encode()

    def offset(self):
        return self._offset

    def error(self):
        return None


class Caida(Exception):
    pass


class ConsumidorFalso:
    """Lee desde el último offset confirmado y puede caerse justo antes de confirmar."""

    def __init__(self, pedidos, base, desde=0, cae_en=None):
        self.mensajes = [Mensaje(n, p) for n, p in enumerate(pedidos)][desde:]
        self.confirmado = desde
        self.base, self.cae_en = base, cae_en
        self.cerrado = False

    def poll(self, timeout=None):
        return self.mensajes.pop(0) if self.mensajes else None

    def commit(self, message=None, asynchronous=True):
        assert message is not None and not asynchronous, "confirma el mensaje y espera la respuesta"
        lectura = sqlite3.connect(self.base)          # otra conexión: solo ve lo ya guardado
        fila = lectura.execute("SELECT estado FROM pedidos WHERE pedido_id = ?",
                               (message.pedido["pedido_id"],)).fetchone()
        lectura.close()
        assert fila == (message.pedido["estado"],), (
            "confirmas el offset antes de guardar en la base de datos")
        if message.offset() == self.cae_en:
            raise Caida()
        self.confirmado = message.offset() + 1

    def close(self):
        self.cerrado = True


def crear_tabla(conexion):
    conexion.execute("CREATE TABLE pedidos (pedido_id TEXT PRIMARY KEY, estado TEXT, total REAL)")
    conexion.commit()


def cargar(consumidor, conexion):
    procesados = 0
    try:
        while (mensaje := consumidor.poll(1.0)) is not None:
            conexion.execute(
                "INSERT INTO pedidos VALUES (:pedido_id, :estado, :total) "
                "ON CONFLICT (pedido_id) DO UPDATE SET estado = excluded.estado, total = excluded.total",
                json.loads(mensaje.value()))
            conexion.commit()
            consumidor.commit(message=mensaje, asynchronous=False)
            procesados += 1
    finally:
        consumidor.close()
    return procesados


def fila(pedido_id, estado, total):
    return {"pedido_id": pedido_id, "estado": estado, "total": total}


PEDIDOS = [fila("P1", "nuevo", 40.0), fila("P2", "nuevo", 15.5), fila("P1", "pagado", 40.0),
           fila("P3", "nuevo", 99.0), fila("P2", "enviado", 15.5)]
ESPERADO = [("P1", "pagado", 40.0), ("P2", "enviado", 15.5), ("P3", "nuevo", 99.0)]


def comprobar():
    with tempfile.TemporaryDirectory() as carpeta:
        base = Path(carpeta) / "pedidos.db"
        conexion = sqlite3.connect(base)
        crear_tabla(conexion)

        primero = ConsumidorFalso(PEDIDOS, base, cae_en=2)
        try:
            cargar(primero, conexion)
        except Caida:
            pass
        else:
            raise AssertionError("si el commit del offset falla, el error tiene que salir")
        assert primero.cerrado, "close() también cuando hay una caída"
        assert primero.confirmado == 2, "se confirma mensaje a mensaje"
        conexion.close()

        conexion = sqlite3.connect(base)      # el proceso arranca de nuevo
        segundo = ConsumidorFalso(PEDIDOS, base, desde=primero.confirmado)
        assert cargar(segundo, conexion) == 3, "tras el reinicio se releen tres mensajes"
        filas = conexion.execute("SELECT * FROM pedidos ORDER BY pedido_id").fetchall()
        assert filas == ESPERADO, f"la tabla queda así: {filas}"
        assert segundo.cerrado and segundo.confirmado == 5, "falta confirmar o cerrar"
        conexion.close()


if __name__ == "__main__":
    try:
        comprobar()
    except NotImplementedError as error:
        sys.exit(f"Sin resolver: {error}")
    except (AssertionError, sqlite3.Error) as error:
        sys.exit(f"No pasa: {error}")
    print("Práctica superada")
