package soluciones;

/*
 * Práctica 2 · Un mensaje que falla no puede adelantar el offset
 *
 * Completa procesar(). Trabaja el lote partición a partición:
 *
 * - Llama a trabajo con cada registro, en orden.
 * - Si trabajo lanza una excepción, no sigas con esa partición: vuelve a colocar el consumidor
 *   en el registro que ha fallado (seek) para que se repita en el siguiente poll(). Las demás
 *   particiones siguen su curso.
 * - Confirma cada partición con commitSync hasta el último registro que ha salido bien.
 * - Devuelve cuántos registros han salido bien.
 *
 * No necesitas Kafka: MockConsumer simula el broker.
 * Ejecuta:  cd 05-consumers/practicas && mvn -q compile exec:exec -Dmain=soluciones.Practica2Resuelta
 */
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

public class Practica2Resuelta {

    static int procesar(Consumer<String, String> consumidor, ConsumerRecords<String, String> lote,
                        java.util.function.Consumer<ConsumerRecord<String, String>> trabajo) {
        int hechos = 0;
        for (var particion : lote.partitions()) {
            long siguiente = -1;
            for (var registro : lote.records(particion)) {
                try {
                    trabajo.accept(registro);
                } catch (RuntimeException error) {
                    consumidor.seek(particion, registro.offset());
                    break;
                }
                siguiente = registro.offset() + 1;
                hechos++;
            }
            if (siguiente >= 0) {
                consumidor.commitSync(Map.of(particion, new OffsetAndMetadata(siguiente)));
            }
        }
        return hechos;
    }

    static final TopicPartition P0 = new TopicPartition("pedidos", 0);
    static final TopicPartition P1 = new TopicPartition("pedidos", 1);
    static final TopicPartition P2 = new TopicPartition("pedidos", 2);

    static void anadir(MockConsumer<String, String> consumidor, int particion, int desde, int hasta) {
        for (int offset = desde; offset < hasta; offset++) {
            consumidor.addRecord(new ConsumerRecord<>("pedidos", particion, offset, "k", "{}"));
        }
    }

    static Long confirmado(MockConsumer<String, String> consumidor, TopicPartition particion) {
        var offset = consumidor.committed(Set.of(particion)).get(particion);
        return offset == null ? null : offset.offset();
    }

    static void comprobar() {
        var consumidor = new MockConsumer<String, String>("earliest");
        consumidor.assign(List.of(P0, P1, P2));
        consumidor.updateBeginningOffsets(Map.of(P0, 0L, P1, 0L, P2, 0L));
        anadir(consumidor, 0, 0, 4);
        anadir(consumidor, 1, 0, 3);
        anadir(consumidor, 2, 0, 2);
        var vistos = new ArrayList<String>();
        var fallos = new ArrayList<>(List.of("0-2", "2-0"));       // cada uno falla una vez
        java.util.function.Consumer<ConsumerRecord<String, String>> trabajo = r -> {
            var id = r.partition() + "-" + r.offset();
            if (fallos.remove(id)) {
                throw new IllegalStateException("la base de datos no responde");
            }
            vistos.add(id);
        };

        var hechos = procesar(consumidor, consumidor.poll(Duration.ZERO), trabajo);
        afirmar(hechos == 5, "salen bien 5 registros, no " + hechos);
        afirmar(Long.valueOf(2).equals(confirmado(consumidor, P0)), "en la partición 0 se confirma el 2");
        afirmar(Long.valueOf(3).equals(confirmado(consumidor, P1)), "en la partición 1 se confirma el 3");
        afirmar(confirmado(consumidor, P2) == null, "en la 2 falla el primero: no hay nada que confirmar");
        afirmar(consumidor.position(P0) == 2 && consumidor.position(P2) == 0,
                "vuelve a colocar el consumidor en los registros que han fallado");
        afirmar(!vistos.contains("0-3"), "no proceses lo que va detrás de un fallo en la misma partición");

        anadir(consumidor, 0, 2, 4);     // el broker los vuelve a entregar
        anadir(consumidor, 2, 0, 2);
        hechos = procesar(consumidor, consumidor.poll(Duration.ZERO), trabajo);
        afirmar(hechos == 4, "en la segunda vuelta salen bien los 4 que faltaban, no " + hechos);
        afirmar(Long.valueOf(4).equals(confirmado(consumidor, P0)) && Long.valueOf(2).equals(confirmado(consumidor, P2)),
                "las particiones 0 y 2 quedan confirmadas hasta el final");
        afirmar(vistos.size() == 9, "ni un registro perdido ni repetido");
    }

    public static void main(String[] args) {
        try {
            comprobar();
        } catch (UnsupportedOperationException e) {
            System.out.println("Sin resolver: " + e.getMessage());
            System.exit(1);
        } catch (AssertionError | IllegalStateException e) {
            System.out.println("No pasa: " + e.getMessage());
            System.exit(1);
        }
        System.out.println("Práctica superada");
    }

    static void afirmar(boolean condicion, String mensaje) {
        if (!condicion) {
            throw new AssertionError(mensaje);
        }
    }
}
