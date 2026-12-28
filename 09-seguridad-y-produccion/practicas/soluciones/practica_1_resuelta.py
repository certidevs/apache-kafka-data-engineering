"""Práctica 1 · Decidir como StandardAuthorizer

Completa permitido(): devuelve True si el principal puede hacer la operación desde ese host
sobre el recurso, con estas reglas:

1. Un superusuario puede todo.
2. Una ACL se aplica si coinciden el tipo de recurso, el nombre (LITERAL: igual o "*";
   PREFIXED: empieza por él), el principal (igual o "User:*") y el host ("*", la misma IP o
   una subred en notación CIDR, como 10.0.2.0/24).
3. Si se aplica un DENY de esa operación (o de ALL), la respuesta es no.
4. Si se aplica un ALLOW de esa operación (o de ALL), es sí. Además, ALLOW de READ, WRITE,
   DELETE o ALTER permite DESCRIBE.
5. En cualquier otro caso, no.

No necesitas Kafka. Ejecuta:  uv run python 09-seguridad-y-produccion/practicas/soluciones/practica_1_resuelta.py
"""
import ipaddress
import sys


def acl(principal, operacion, nombre, permiso="ALLOW", tipo="TOPIC", host="*", patron="LITERAL"):
    return {"principal": principal, "operacion": operacion, "nombre": nombre, "permiso": permiso,
            "tipo": tipo, "host": host, "patron": patron}


ACLS = [
    acl("User:web", "WRITE", "pedidos", host="10.0.2.0/24"),
    acl("User:cargador", "READ", "pedidos"),
    acl("User:cargador", "READ", "cargador-", tipo="GROUP", patron="PREFIXED"),
    acl("User:analista", "ALL", "pedidos-resumen", patron="PREFIXED"),
    acl("User:analista", "DELETE", "pedidos-resumen", permiso="DENY", patron="PREFIXED"),
    acl("User:*", "READ", "catalogo"),
    acl("User:becario", "ALL", "*"),
    acl("User:becario", "READ", "nominas", permiso="DENY"),
]


def aplica(regla, principal, host, tipo, nombre):
    if regla["tipo"] != tipo or regla["principal"] not in (principal, "User:*"):
        return False
    if regla["patron"] == "PREFIXED":
        if not nombre.startswith(regla["nombre"]):
            return False
    elif regla["nombre"] not in (nombre, "*"):
        return False
    return regla["host"] == "*" or ipaddress.ip_address(host) in ipaddress.ip_network(regla["host"])


def permitido(principal, host, operacion, tipo, nombre, acls=ACLS, superusuarios=("User:admin",)):
    if principal in superusuarios:
        return True
    reglas = [r for r in acls if aplica(r, principal, host, tipo, nombre)]
    if any(r["permiso"] == "DENY" and r["operacion"] in (operacion, "ALL") for r in reglas):
        return False
    sirven = {operacion, "ALL"}
    if operacion == "DESCRIBE":
        sirven |= {"READ", "WRITE", "DELETE", "ALTER"}
    return any(r["permiso"] == "ALLOW" and r["operacion"] in sirven for r in reglas)


CASOS = [
    (("User:admin", "1.2.3.4", "DELETE", "TOPIC", "nominas"), True, "el superusuario puede todo"),
    (("User:web", "10.0.2.15", "WRITE", "TOPIC", "pedidos"), True, "la web escribe desde su subred"),
    (("User:web", "10.0.3.15", "WRITE", "TOPIC", "pedidos"), False, "fuera de la subred, no"),
    (("User:web", "10.0.2.15", "DESCRIBE", "TOPIC", "pedidos"), True, "WRITE permite DESCRIBE"),
    (("User:web", "10.0.2.15", "READ", "TOPIC", "pedidos"), False, "WRITE no permite leer"),
    (("User:cargador", "10.0.9.1", "READ", "GROUP", "cargador-pedidos"), True, "grupo por prefijo"),
    (("User:cargador", "10.0.9.1", "READ", "TOPIC", "cargador-pedidos"), False, "esa regla es de grupo"),
    (("User:cargador", "10.0.9.1", "READ", "TOPIC", "pedidos-resumen"), False, "literal: el nombre exacto"),
    (("User:analista", "10.0.9.2", "READ", "TOPIC", "pedidos-resumen-semanal"), True, "ALL por prefijo"),
    (("User:analista", "10.0.9.2", "DELETE", "TOPIC", "pedidos-resumen"), False, "DENY gana a ALLOW"),
    (("User:analista", "10.0.9.2", "DESCRIBE", "TOPIC", "pedidos-resumen"), True, "DENY DELETE no quita DESCRIBE"),
    (("User:analista", "10.0.9.2", "READ", "TOPIC", "pedidos"), False, "el prefijo no cubre pedidos"),
    (("User:nadie", "10.0.9.3", "READ", "TOPIC", "catalogo"), True, "User:* es cualquiera"),
    (("User:nadie", "10.0.9.3", "READ", "TOPIC", "pedidos"), False, "sin reglas, no"),
    (("User:becario", "10.0.9.4", "WRITE", "TOPIC", "nominas"), True, "ALL sobre * incluye escribir"),
    (("User:becario", "10.0.9.4", "READ", "TOPIC", "nominas"), False, "el DENY concreto gana"),
    (("User:becario", "10.0.9.4", "DESCRIBE", "TOPIC", "nominas"), True, "DENY READ no quita DESCRIBE"),
]


def comprobar():
    for argumentos, esperado, motivo in CASOS:
        obtenido = permitido(*argumentos)
        assert obtenido is esperado, f"{argumentos} da {obtenido}: {motivo}"


if __name__ == "__main__":
    try:
        comprobar()
    except NotImplementedError as error:
        sys.exit(f"Sin resolver: {error}")
    except (AssertionError, KeyError, ValueError, TypeError) as error:
        sys.exit(f"No pasa: {error}")
    print("Práctica superada")
