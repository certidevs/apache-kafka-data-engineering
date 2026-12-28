# Prácticas de producers

1. `Practica1.java`: un particionador que reserva la partición 0 para los clientes VIP.
2. `Practica2.java`: enviar sin bloquear y saber qué pedidos no han llegado.
3. `practica_3.py`: simular cuándo sale cada lote según `batch.size` y `linger.ms`.

Las soluciones están en `soluciones/`. Las de Java se ejecutan con
`mvn -q compile exec:exec -Dmain=soluciones.Practica1Resuelta` desde esta carpeta.
