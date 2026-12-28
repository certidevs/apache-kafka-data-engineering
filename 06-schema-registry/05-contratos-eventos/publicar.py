from pathlib import Path

from confluent_kafka.schema_registry import Schema, SchemaRegistryClient

registro = SchemaRegistryClient({"url": "http://localhost:8081"})
for fichero in sorted(Path("esquemas").glob("*.avsc")):
    subject = fichero.stem
    registro.set_compatibility(subject, "FULL_TRANSITIVE")
    registro.register_schema(subject, Schema(fichero.read_text(encoding="utf-8"), "AVRO"))
    print(subject, "versiones", registro.get_versions(subject))
