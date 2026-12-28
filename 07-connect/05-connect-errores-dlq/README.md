# Cuando un conector falla

Un mensaje roto detiene un sink: saltarlo moviendo el offset, tolerarlo, apartarlo en una cola de fallidos y vigilar.
`compose.yaml`, un JSON por conector y `vigilar.py`; las órdenes están en `ordenes.sh`.
