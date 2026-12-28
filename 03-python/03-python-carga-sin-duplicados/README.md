# Cargar en PostgreSQL sin duplicar

Carga los pedidos en PostgreSQL y provoca fallos para ver duplicados, y cómo se evitan con una clave y `ON CONFLICT`.
`compose.yaml` añade PostgreSQL al laboratorio; las órdenes están en `ordenes.sh`.
