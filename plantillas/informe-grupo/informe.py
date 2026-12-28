"""Informe del retraso de un grupo de consumidores, en Markdown.

    uv run python plantillas/informe-grupo/informe.py --grupo almacen --umbral 100

Sale con código 1 si alguna partición supera el umbral, para usarlo en una tarea programada.
"""
import argparse
import os
import sys
from dataclasses import dataclass

from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec


@dataclass
class Particion:
    topic: str
    numero: int
    confirmado: int | None
    primero: int
    ultimo: int

    @property
    def retraso(self):
        desde = self.primero if self.confirmado is None else self.confirmado
        return max(self.ultimo - desde, 0)


def existe(admin, grupo):
    """Preguntar por los offsets de un grupo que no existe obliga a buscarle un coordinador, y en un clúster
    recién arrancado esa consulta puede quedarse colgada. Listar los grupos no lo necesita."""
    listado = admin.list_consumer_groups(request_timeout=10).result()
    if any(g.group_id == grupo for g in listado.valid):
        return True
    if listado.errors:
        raise listado.errors[0]  # algún broker no ha contestado: no se puede saber si existe
    return False


def recoger(admin, grupo, topics=()):
    """Devuelve las particiones de los topics que lee el grupo (y los que añadas en topics)."""
    confirmados = {}
    if existe(admin, grupo):
        respuesta = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(grupo)])[grupo].result()
        confirmados = {(tp.topic, tp.partition): tp.offset for tp in respuesta.topic_partitions if tp.offset >= 0}
    nombres = sorted({topic for topic, _ in confirmados} | set(topics))
    if not nombres:
        raise ValueError(f"el grupo {grupo} no ha confirmado nada: indica los topics con --topic")
    existentes = admin.list_topics(timeout=10).topics
    for nombre in nombres:
        if nombre not in existentes:
            raise ValueError(f"no existe el topic {nombre}")
    claves = [(nombre, p) for nombre in nombres for p in sorted(existentes[nombre].partitions)]

    def offsets(cuales):
        futuros = admin.list_offsets({TopicPartition(t, p): cuales for t, p in claves})
        return {(tp.topic, tp.partition): futuro.result().offset for tp, futuro in futuros.items()}

    primeros, ultimos = offsets(OffsetSpec.earliest()), offsets(OffsetSpec.latest())
    return [Particion(t, p, confirmados.get((t, p)), primeros[t, p], ultimos[t, p]) for t, p in claves]


def informe(grupo, particiones, umbral, estado=""):
    atrasadas = [p for p in particiones if p.retraso > umbral]
    lineas = [f"# Retraso del grupo {grupo}", "",
              f"{estado}Umbral: {umbral} mensajes.", "",
              "| Topic | Partición | Confirmado | Último | Retraso | Situación |",
              "|---|---|---|---|---|---|"]
    for p in particiones:
        confirmado = "sin confirmar" if p.confirmado is None else p.confirmado
        situacion = "retrasada" if p.retraso > umbral else "al día"
        lineas.append(f"| {p.topic} | {p.numero} | {confirmado} | {p.ultimo} | {p.retraso} | {situacion} |")
    lineas += ["", f"Particiones retrasadas: {len(atrasadas)} de {len(particiones)}. "
                   f"Retraso total: {sum(p.retraso for p in particiones)} mensajes."]
    return "\n".join(lineas) + "\n"


def estado_del_grupo(admin, grupo):
    if not existe(admin, grupo):
        return "Estado del grupo: no existe. "
    descripcion = admin.describe_consumer_groups([grupo])[grupo].result()
    return f"Estado del grupo: {descripcion.state.name}, miembros: {len(descripcion.members)}. "


def principal(argumentos=None, admin=None):
    opciones = argparse.ArgumentParser(description="Retraso de un grupo de consumidores")
    opciones.add_argument("--grupo", required=True)
    opciones.add_argument("--umbral", type=int, default=1000, help="mensajes de retraso admitidos")
    opciones.add_argument("--topic", action="append", default=[], help="topic aunque no tenga offsets")
    opciones.add_argument("--bootstrap", default=os.environ.get("BOOTSTRAP_SERVERS", "localhost:9092"))
    opciones.add_argument("--salida", help="fichero Markdown; si falta, se escribe por pantalla")
    args = opciones.parse_args(argumentos)

    admin = admin or AdminClient({"bootstrap.servers": args.bootstrap})
    try:
        particiones = recoger(admin, args.grupo, args.topic)
    except ValueError as error:
        print(f"Error: {error}", file=sys.stderr)
        return 2
    texto = informe(args.grupo, particiones, args.umbral, estado_del_grupo(admin, args.grupo))
    if args.salida:
        with open(args.salida, "w", encoding="utf-8") as fichero:
            fichero.write(texto)
    else:
        print(texto, end="")
    return 1 if any(p.retraso > args.umbral for p in particiones) else 0


if __name__ == "__main__":
    sys.exit(principal())
