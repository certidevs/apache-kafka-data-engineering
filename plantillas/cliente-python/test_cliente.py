import pytest

from cliente import ErrorDeEnvio, ErrorPermanente, consumir, enviar_confirmado, tratar


class Mensaje:
    def __init__(self, offset, valor=b"{}", error=None):
        self._offset, self._valor, self._error = offset, valor, error

    def topic(self):
        return "pedidos"

    def partition(self):
        return 0

    def offset(self):
        return self._offset

    def key(self):
        return b"24"

    def value(self):
        return self._valor

    def error(self):
        return self._error


class Consumidor:
    def __init__(self, mensajes, diario):
        self.mensajes, self.diario = list(mensajes), diario
        self.cerrado = False

    def poll(self, timeout):
        return self.mensajes.pop(0) if self.mensajes else None

    def commit(self, message, asynchronous):
        self.diario.append(("commit", message.offset()))

    def close(self):
        self.cerrado = True


class Productor:
    def __init__(self, diario, error=None, llenos=0):
        self.diario, self.error, self.llenos = diario, error, llenos
        self.enviados = []
        self.avisos = []

    def produce(self, topic, key, value, headers, on_delivery):
        if self.llenos:
            self.llenos -= 1
            raise BufferError("cola llena")
        self.enviados.append((topic, key, value, dict(headers or [])))
        self.avisos.append(on_delivery)

    def poll(self, timeout):
        return 0

    def flush(self, timeout):
        for avisar in self.avisos:
            self.diario.append(("envío", self.error))
            avisar(self.error, None)
        self.avisos.clear()


def quedan(consumidor):
    return lambda: bool(consumidor.mensajes)


def test_procesa_y_confirma_en_orden():
    diario = []
    consumidor = Consumidor([Mensaje(0), Mensaje(1)], diario)

    cuenta = consumir(consumidor, lambda m: diario.append(("trabajo", m.offset())), Productor(diario),
                      "pedidos.errores", seguir=quedan(consumidor))

    assert diario == [("trabajo", 0), ("commit", 0), ("trabajo", 1), ("commit", 1)]
    assert cuenta == {"procesado": 2}
    assert consumidor.cerrado


def test_reintenta_con_esperas_crecientes():
    esperas, intentos = [], []

    def falla_dos_veces(mensaje):
        intentos.append(mensaje.offset())
        if len(intentos) < 3:
            raise ConnectionError("la base de datos no responde")

    productor = Productor([])
    resultado = tratar(Mensaje(5), falla_dos_veces, productor, "errores", espera=2.0, dormir=esperas.append)

    assert resultado == "procesado"
    assert esperas == [2.0, 4.0]
    assert productor.enviados == []


def test_un_error_permanente_va_al_topic_de_errores_sin_reintentos():
    def falla(mensaje):
        raise ErrorPermanente("falta el cliente")

    esperas, productor = [], Productor([])
    resultado = tratar(Mensaje(7, b"roto"), falla, productor, "pedidos.errores", dormir=esperas.append)

    assert resultado == "apartado"
    assert esperas == []
    assert productor.enviados == [("pedidos.errores", b"24", b"roto",
                                   {"motivo": "falta el cliente", "origen": "pedidos/0/7"})]


def test_con_los_reintentos_agotados_se_aparta():
    def falla(mensaje):
        raise TimeoutError("sin respuesta")

    productor = Productor([])
    resultado = tratar(Mensaje(3), falla, productor, "errores", intentos=2, dormir=lambda s: None)

    assert resultado == "apartado"
    assert productor.enviados[0][3]["motivo"] == "TimeoutError: sin respuesta"


def test_si_no_se_puede_apartar_no_se_confirma():
    def falla(mensaje):
        raise ErrorPermanente("roto")

    diario = []
    consumidor = Consumidor([Mensaje(0), Mensaje(1)], diario)

    with pytest.raises(ErrorDeEnvio):
        consumir(consumidor, falla, Productor(diario, error="Broker: Unknown topic"), "errores",
                 seguir=quedan(consumidor))

    assert [paso for paso in diario if paso[0] == "commit"] == []
    assert consumidor.cerrado


def test_los_errores_del_consumidor_no_se_procesan():
    class Aviso:
        def fatal(self):
            return False

    diario = []
    consumidor = Consumidor([Mensaje(0, error=Aviso()), Mensaje(1)], diario)

    cuenta = consumir(consumidor, lambda m: None, Productor(diario), "errores", seguir=quedan(consumidor))

    assert cuenta == {"procesado": 1}
    assert diario == [("commit", 1)]


def test_reintenta_el_envio_con_la_cola_llena():
    productor = Productor([], llenos=2)

    enviar_confirmado(productor, "errores", b"k", b"v")

    assert [envio[:3] for envio in productor.enviados] == [("errores", b"k", b"v")]


def test_la_cola_llena_no_espera_para_siempre():
    instantes = iter([0.0, 5.0, 11.0])

    with pytest.raises(ErrorDeEnvio, match="sigue llena"):
        enviar_confirmado(Productor([], llenos=100), "errores", b"k", b"v", plazo=10.0,
                          reloj=lambda: next(instantes))
