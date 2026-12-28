"""Práctica 1 · No pierdas ningún mensaje por el camino

Completa enviar_todos(). Envía cada registro (clave, valor) a un topic y devuelve dos listas:
las claves entregadas y las claves que han fallado, en el orden en que llegan las confirmaciones.

- produce() lanza BufferError cuando la cola local está llena: deja que el productor avance
  con poll() y vuelve a intentar ese mismo registro.
- Solo sabes si un mensaje ha llegado dentro de la función que pasas en on_delivery.
- Antes de devolver, vacía la cola con flush(), una sola vez: hacerlo tras cada mensaje frena el envío.

No necesitas Kafka: ProductorFalso se comporta como el Producer de confluent_kafka.
Ejecuta:  uv run python 03-python/practicas/soluciones/practica_1_resuelta.py
"""
import sys


class Mensaje:
    def __init__(self, clave):
        self._clave = clave

    def key(self):
        return self._clave


class ProductorFalso:
    """Guarda pocos mensajes en cola y falla en la entrega de las claves que le digas."""

    def __init__(self, capacidad=3, fallan=()):
        self.capacidad = capacidad
        self.fallan = {clave.encode() for clave in fallan}
        self.cola = []
        self.aceptados = []
        self.llenos = self.flushes = self.turnos = 0

    def produce(self, topic, value=None, key=None, on_delivery=None, callback=None):
        if len(self.cola) >= self.capacidad:
            self.llenos += 1
            assert self.llenos < 1000, "la cola sigue llena: llama a poll() antes de reintentar"
            raise BufferError("Local: Queue full")
        clave = key.encode() if isinstance(key, str) else key
        self.cola.append((clave, on_delivery or callback))
        self.aceptados.append((topic, clave, value))

    def poll(self, timeout=0):
        self.turnos += 1
        if not self.cola or self.turnos % 2:       # la confirmación del broker tarda
            return 0
        clave, avisar = self.cola.pop(0)
        if avisar:
            error = "Broker: Message size too large" if clave in self.fallan else None
            avisar(error, Mensaje(clave))
        return 1

    def flush(self, timeout=None):
        self.flushes += 1
        while self.cola:
            self.poll(0)
        return 0

    def __len__(self):
        return len(self.cola)


def enviar_todos(productor, topic, registros):
    """Devuelve (entregadas, fallidas), dos listas de claves como texto."""
    entregadas, fallidas = [], []

    def anotar(error, mensaje):
        (fallidas if error else entregadas).append(mensaje.key().decode())

    for clave, valor in registros:
        while True:
            try:
                productor.produce(topic, key=clave, value=valor, on_delivery=anotar)
                break
            except BufferError:
                productor.poll(0.1)
        productor.poll(0)
    productor.flush()
    return entregadas, fallidas


def comprobar():
    registros = [(f"C{n}", f'{{"pedido": {n}}}') for n in range(1, 11)]
    productor = ProductorFalso(capacidad=3, fallan={"C5"})
    resultado = enviar_todos(productor, "pedidos", registros)
    assert resultado is not None, "devuelve (entregadas, fallidas)"
    entregadas, fallidas = resultado
    enviados = [(t, c.decode(), v) for t, c, v in productor.aceptados]
    assert enviados == [("pedidos", c, v) for c, v in registros], (
        "cada registro tiene que llegar una vez y en orden, aunque la cola se llene")
    assert entregadas == [c for c, _ in registros if c != "C5"], f"entregadas: {entregadas}"
    assert fallidas == ["C5"], f"la entrega de C5 falla y hay que anotarlo, no {fallidas}"
    assert productor.flushes == 1, "llama a flush() una vez, al terminar"
    assert len(productor) == 0, "queda algún mensaje sin enviar"

    estrecho = ProductorFalso(capacidad=1)
    entregadas, fallidas = enviar_todos(estrecho, "pedidos", registros)
    assert (len(entregadas), fallidas) == (10, []), "con una cola de un mensaje también llegan los diez"


if __name__ == "__main__":
    try:
        comprobar()
    except NotImplementedError as error:
        sys.exit(f"Sin resolver: {error}")
    except (AssertionError, BufferError) as error:
        sys.exit(f"No pasa: {error}")
    print("Práctica superada")
