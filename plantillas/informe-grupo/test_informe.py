from types import SimpleNamespace

import pytest
from confluent_kafka import TopicPartition
from confluent_kafka.admin import OffsetSpec

from informe import Particion, principal, recoger


class Futuro:
    def __init__(self, valor):
        self.valor = valor

    def result(self):
        return self.valor


class Admin:
    """Imita las respuestas de AdminClient: dos particiones confirmadas y una sin confirmar."""

    confirmados = {("pedidos", 0): 10, ("pedidos", 1): 500}
    offsets = {("pedidos", 0): (0, 12), ("pedidos", 1): (0, 500), ("pedidos", 2): (100, 400),
               ("stock", 0): (0, 3)}

    grupos = ["almacen"]
    errores = []

    def list_consumer_groups(self, request_timeout):
        return Futuro(SimpleNamespace(valid=[SimpleNamespace(group_id=g) for g in self.grupos], errors=self.errores))

    def list_consumer_group_offsets(self, peticiones):
        grupo = peticiones[0].group_id
        particiones = [TopicPartition(t, p, o) for (t, p), o in self.confirmados.items()]
        particiones.append(TopicPartition("pedidos", 2, -1001))        # asignada y sin confirmar
        return {grupo: Futuro(SimpleNamespace(topic_partitions=particiones))}

    def list_topics(self, timeout):
        topics = {t: SimpleNamespace(partitions={}) for t, _ in self.offsets}
        for t, p in self.offsets:
            topics[t].partitions[p] = None
        return SimpleNamespace(topics=topics)

    def list_offsets(self, peticion):
        respuesta = {}
        for tp, cual in peticion.items():
            primero, ultimo = self.offsets[tp.topic, tp.partition]
            offset = primero if isinstance(cual, type(OffsetSpec.earliest())) else ultimo
            respuesta[tp] = Futuro(SimpleNamespace(offset=offset))
        return respuesta

    def describe_consumer_groups(self, grupos):
        descripcion = SimpleNamespace(state=SimpleNamespace(name="EMPTY"), members=[])
        return {grupos[0]: Futuro(descripcion)}


def test_recoge_todas_las_particiones_de_los_topics_del_grupo():
    assert recoger(Admin(), "almacen") == [
        Particion("pedidos", 0, 10, 0, 12),
        Particion("pedidos", 1, 500, 0, 500),
        Particion("pedidos", 2, None, 100, 400),
    ]


def test_el_retraso_sin_confirmar_cuenta_desde_el_primer_offset():
    assert [p.retraso for p in recoger(Admin(), "almacen")] == [2, 0, 300]


def test_informe_y_codigo_de_salida(capsys):
    codigo = principal(["--grupo", "almacen", "--umbral", "100"], admin=Admin())

    salida = capsys.readouterr().out
    assert codigo == 1
    assert "Estado del grupo: EMPTY, miembros: 0. Umbral: 100 mensajes." in salida
    assert "| pedidos | 2 | sin confirmar | 400 | 300 | retrasada |" in salida
    assert "Particiones retrasadas: 1 de 3. Retraso total: 302 mensajes." in salida


def test_sin_particiones_retrasadas_sale_con_cero(tmp_path, capsys):
    fichero = tmp_path / "informe.md"

    codigo = principal(["--grupo", "almacen", "--umbral", "1000", "--topic", "stock",
                        "--salida", str(fichero)], admin=Admin())

    assert codigo == 0
    assert "| stock | 0 | sin confirmar | 3 | 3 | al día |" in fichero.read_text(encoding="utf-8")
    assert capsys.readouterr().out == ""


def test_un_topic_que_no_existe_se_avisa(capsys):
    assert principal(["--grupo", "almacen", "--topic", "nada"], admin=Admin()) == 2
    assert "no existe el topic nada" in capsys.readouterr().err


def test_de_un_grupo_que_no_existe_no_se_consulta_nada_mas(capsys):
    class SinGrupo(Admin):
        grupos = []

        def list_consumer_group_offsets(self, peticiones):
            raise AssertionError("se ha preguntado por los offsets de un grupo que no existe")

        def describe_consumer_groups(self, grupos):
            raise AssertionError("se ha pedido la descripción de un grupo que no existe")

    assert principal(["--grupo", "nadie", "--topic", "stock"], admin=SinGrupo()) == 0
    salida = capsys.readouterr().out
    assert "Estado del grupo: no existe." in salida
    assert "| stock | 0 | sin confirmar | 3 | 3 | al día |" in salida


def test_si_un_broker_no_contesta_no_se_da_por_inexistente():
    class SinRespuesta(Admin):
        grupos = []
        errores = [RuntimeError("broker caído")]

    with pytest.raises(RuntimeError, match="broker caído"):
        recoger(SinRespuesta(), "almacen")
