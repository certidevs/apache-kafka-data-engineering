"""Práctica 2 · Escribe las órdenes

Devuelve los argumentos de cada herramienta de consola como una lista, por ejemplo
["--bootstrap-server", "localhost:9092", "--list"]. Todas llevan el bootstrap de tu equipo.

1. crear_topic(): para kafka-topics.sh. El topic tiene las particiones y copias pedidas y
   guarda los mensajes `dias` días (retention.ms se mide en milisegundos).
2. leer_desde(): para kafka-console-consumer.sh. Lee `cuantos` mensajes de una partición a
   partir de un offset y muestra la clave, la partición y el offset.
3. cambiar_retencion(): para kafka-configs.sh. Cambia la retención de un topic que ya existe.

Después pruébalas en el laboratorio, con docker compose exec kafka /opt/kafka/bin/...
Ejecuta:  uv run python 02-instalacion-y-entorno/practicas/soluciones/practica_2_resuelta.py
"""
import sys

SERVIDOR = ["--bootstrap-server", "localhost:9092"]


def milisegundos(dias):
    return str(dias * 24 * 60 * 60 * 1000)


def crear_topic(nombre, particiones, copias, dias):
    return SERVIDOR + ["--create", "--topic", nombre, "--partitions", str(particiones),
                       "--replication-factor", str(copias),
                       "--config", f"retention.ms={milisegundos(dias)}"]


def leer_desde(topic, particion, offset, cuantos):
    argumentos = SERVIDOR + ["--topic", topic, "--partition", str(particion),
                             "--offset", str(offset), "--max-messages", str(cuantos)]
    for propiedad in ("print.key", "print.partition", "print.offset"):
        argumentos += ["--formatter-property", f"{propiedad}=true"]
    return argumentos


def cambiar_retencion(topic, dias):
    return SERVIDOR + ["--alter", "--entity-type", "topics", "--entity-name", topic,
                       "--add-config", f"retention.ms={milisegundos(dias)}"]


def opciones(argumentos):
    """Agrupa los argumentos por opción, sin importar el orden."""
    resultado, actual = {}, None
    for argumento in argumentos:
        assert isinstance(argumento, str), f"todos los argumentos son texto, no {argumento!r}"
        if argumento.startswith("--"):
            actual = argumento
            resultado.setdefault(actual, [])
        else:
            assert actual, f"{argumento!r} no sigue a ninguna opción"
            resultado[actual].append(argumento)
    return resultado


def esperado(argumentos, deseado):
    hay = opciones(argumentos)
    assert hay.get("--bootstrap-server") == ["localhost:9092"], "falta el bootstrap de tu equipo"
    for opcion, valores in deseado.items():
        assert opcion in hay, f"falta la opción {opcion}"
        assert sorted(hay[opcion]) == sorted(valores), f"{opcion} lleva {hay[opcion]}, no {valores}"
    sobran = set(hay) - set(deseado) - {"--bootstrap-server"}
    assert not sobran, f"sobran las opciones {sorted(sobran)}"


def comprobar():
    esperado(crear_topic("devoluciones", 6, 1, 3), {
        "--create": [], "--topic": ["devoluciones"], "--partitions": ["6"],
        "--replication-factor": ["1"], "--config": ["retention.ms=259200000"]})
    esperado(leer_desde("pedidos", 2, 1500, 4), {
        "--topic": ["pedidos"], "--partition": ["2"], "--offset": ["1500"],
        "--max-messages": ["4"],
        "--formatter-property": ["print.key=true", "print.partition=true", "print.offset=true"]})
    esperado(cambiar_retencion("pedidos", 30), {
        "--alter": [], "--entity-type": ["topics"], "--entity-name": ["pedidos"],
        "--add-config": ["retention.ms=2592000000"]})


if __name__ == "__main__":
    try:
        comprobar()
    except NotImplementedError as error:
        sys.exit(f"Sin resolver: {error}")
    except AssertionError as error:
        sys.exit(f"No pasa: {error}")
    print("Práctica superada")
