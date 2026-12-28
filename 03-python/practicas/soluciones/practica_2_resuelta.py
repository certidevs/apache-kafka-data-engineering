"""Práctica 2 · Un bucle de consumo que aguanta lo que le echen

Completa contar_por_canal(). Recibe un consumidor ya configurado y devuelve cuántos pedidos
hay de cada canal y cuántos mensajes no eran JSON válido.

- poll(1.0) devuelve None si no hay nada: tras `maximo_vacios` seguidos, termina.
- Un mensaje con error() no se procesa.
- Confirma cada mensaje procesado con commit(message=..., asynchronous=False), también los
  que no sean JSON válido, para que no vuelvan una y otra vez.
- Si llega KeyboardInterrupt, para y devuelve lo contado hasta entonces.
- Cierra siempre el consumidor con close(), pase lo que pase.

No necesitas Kafka: ConsumidorFalso se comporta como el Consumer de confluent_kafka.
Ejecuta:  uv run python 03-python/practicas/soluciones/practica_2_resuelta.py
"""
import json
import sys


class Mensaje:
    def __init__(self, valor=None, error=None):
        self._valor, self._error = valor, error

    def value(self):
        return self._valor

    def error(self):
        return self._error


class ConsumidorFalso:
    """Entrega un guion: mensajes, None (silencio) o excepciones que se lanzan al pedirlos."""

    def __init__(self, guion):
        self.guion = list(guion)
        self.confirmados = []
        self.pedidas = 0
        self.cerrado = False

    def poll(self, timeout=None):
        assert not self.cerrado, "no llames a poll() después de close()"
        self.pedidas += 1
        assert self.pedidas <= len(self.guion) + 10, "el bucle no termina"
        siguiente = self.guion.pop(0) if self.guion else None
        if isinstance(siguiente, BaseException):
            raise siguiente
        return siguiente

    def commit(self, message=None, asynchronous=True):
        assert message is not None and not asynchronous, "confirma el mensaje y espera la respuesta"
        self.confirmados.append(message)

    def close(self):
        self.cerrado = True


def contar_por_canal(consumidor, maximo_vacios=3):
    """Devuelve (dict canal -> pedidos, mensajes no válidos)."""
    canales, no_validos, vacios = {}, 0, 0
    try:
        while vacios < maximo_vacios:
            mensaje = consumidor.poll(1.0)
            if mensaje is None:
                vacios += 1
                continue
            vacios = 0
            if mensaje.error():
                continue
            try:
                canal = json.loads(mensaje.value())["canal"]
                canales[canal] = canales.get(canal, 0) + 1
            except (ValueError, KeyError, TypeError):
                no_validos += 1
            consumidor.commit(message=mensaje, asynchronous=False)
    except KeyboardInterrupt:
        pass
    finally:
        consumidor.close()
    return canales, no_validos


def pedido(canal):
    return Mensaje(json.dumps({"canal": canal}).encode())


def comprobar():
    buenos = [pedido("web"), pedido("app"), pedido("web")]
    roto = Mensaje(b"{sin cerrar")
    caido = Mensaje(error="Broker: Unknown topic or partition")
    consumidor = ConsumidorFalso([buenos[0], None, buenos[1], roto, caido, buenos[2]])
    resultado = contar_por_canal(consumidor)
    assert resultado == ({"web": 2, "app": 1}, 1), f"resultado: {resultado}"
    assert consumidor.cerrado, "falta close()"
    assert consumidor.confirmados == [buenos[0], buenos[1], roto, buenos[2]], (
        "confirma los procesados y el roto, pero no el que trae error()")
    assert consumidor.pedidas == 9, "termina tras tres silencios seguidos, contados desde el último mensaje"

    parado = ConsumidorFalso([pedido("tienda"), KeyboardInterrupt(), pedido("web")])
    assert contar_por_canal(parado) == ({"tienda": 1}, 0), "con Ctrl+C se devuelve lo contado"
    assert parado.cerrado, "close() también con Ctrl+C"

    roto_del_todo = ConsumidorFalso([RuntimeError("se ha caído la red")])
    try:
        contar_por_canal(roto_del_todo)
    except RuntimeError:
        pass
    else:
        raise AssertionError("un error desconocido no se traga: tiene que salir")
    assert roto_del_todo.cerrado, "close() también cuando hay un error"


if __name__ == "__main__":
    try:
        comprobar()
    except NotImplementedError as error:
        sys.exit(f"Sin resolver: {error}")
    except AssertionError as error:
        sys.exit(f"No pasa: {error}")
    print("Práctica superada")
