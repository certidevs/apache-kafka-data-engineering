import os
import re
from confluent_kafka.admin import AdminClient

SERVIDOR = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")

def probar(nombre, extra):
    errores = []
    cliente = AdminClient({
        "bootstrap.servers": SERVIDOR,
        "broker.address.family": "v4",
        "log_level": 0,
        "error_cb": lambda e: errores.append(f"{e.name()}: {e.str()}"),
        **extra,
    })
    print(f"=== {nombre} ===")
    try:
        meta = cliente.list_topics(timeout=10)
        print("OK:", sorted(t for t in meta.topics if not t.startswith("_")))
    except Exception as err:
        print("EXCEPCION:", err.args[0].name())
        for _ in range(20):
            cliente.poll(0.25)
            if any(m.startswith(("_SSL", "_AUTH")) for m in errores):
                break
        reales = [m for m in errores if m.startswith(("_SSL", "_AUTH"))]
        motivo = reales[0] if reales else (errores[0] if errores else "")
        motivo = re.sub(r"\S+://\S+: ", "", motivo).split(" (after")[0]
        print("MOTIVO:", motivo)

tls = {"security.protocol": "SASL_SSL", "sasl.mechanism": "SCRAM-SHA-512",
       "sasl.username": "web", "ssl.ca.location": "certs/ca.crt"}
probar("sin cifrar", {"security.protocol": "PLAINTEXT"})
probar("clave mal", tls | {"sasl.password": "clave-equivocada"})
probar("clave bien", tls | {"sasl.password": os.environ["KAFKA_PASS"]})
