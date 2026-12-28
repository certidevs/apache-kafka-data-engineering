package soluciones;

/*
 * Práctica 1 · No pierdas trabajo en un reequilibrio
 *
 * El consumidor procesa registro a registro y, cuando una partición cambia de dueño, hay que
 * dejar confirmado lo que ya está hecho. Completa Confirmador:
 *
 * - procesado(registro) apunta que ese registro ya está hecho.
 * - Al perder una partición de forma ordenada (onPartitionsRevoked), confirma con commitSync el
 *   siguiente offset que habrá que leer de las particiones que se van, y solo de esas.
 * - Si la partición ya se ha perdido (onPartitionsLost), otro la tiene: no confirmes nada.
 * - En los dos casos, olvida lo que tenías apuntado de esas particiones.
 *
 * No necesitas Kafka: MockConsumer simula el broker y los reequilibrios.
 * Ejecuta:  cd 05-consumers/practicas && mvn -q compile exec:exec -Dmain=soluciones.Practica1Resuelta
 */
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetCommitCallback;
import org.apache.kafka.common.TopicPartition;

public class Practica1Resuelta {

    static class Confirmador implements ConsumerRebalanceListener {
        private final Consumer<String, String> consumidor;
        private final Map<TopicPartition, OffsetAndMetadata> pendientes = new HashMap<>();

        Confirmador(Consumer<String, String> consumidor) {
            this.consumidor = consumidor;
        }

        void procesado(ConsumerRecord<String, String> registro) {
            pendientes.put(new TopicPartition(registro.topic(), registro.partition()),
                    new OffsetAndMetadata(registro.offset() + 1));
        }

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> particiones) {
            var confirmar = new HashMap<TopicPartition, OffsetAndMetadata>();
            for (var particion : particiones) {
                var offset = pendientes.remove(particion);
                if (offset != null) {
                    confirmar.put(particion, offset);
                }
            }
            if (!confirmar.isEmpty()) {
                consumidor.commitSync(confirmar);
            }
        }

        @Override
        public void onPartitionsLost(Collection<TopicPartition> particiones) {
            particiones.forEach(pendientes::remove);
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> particiones) {
        }
    }

    static final TopicPartition P0 = new TopicPartition("pedidos", 0);
    static final TopicPartition P1 = new TopicPartition("pedidos", 1);

    /** Apunta cada confirmación que llega, para poder comprobarlas. */
    static class Espia extends MockConsumer<String, String> {
        final Map<TopicPartition, Long> confirmados = new HashMap<>();

        Espia() {
            super("earliest");
        }

        @Override
        public synchronized void commitAsync(Map<TopicPartition, OffsetAndMetadata> offsets, OffsetCommitCallback aviso) {
            offsets.forEach((particion, offset) -> confirmados.put(particion, offset.offset()));
            super.commitAsync(offsets, aviso);
        }
    }

    static void comprobar() {
        var consumidor = new Espia();
        var confirmador = new Confirmador(consumidor);
        consumidor.subscribe(List.of("pedidos"), confirmador);
        consumidor.rebalance(List.of(P0, P1));
        consumidor.updateBeginningOffsets(Map.of(P0, 0L, P1, 0L));
        for (int offset = 0; offset < 3; offset++) {
            consumidor.addRecord(new ConsumerRecord<>("pedidos", 0, offset, "c1", "{}"));
        }
        for (int offset = 0; offset < 2; offset++) {
            consumidor.addRecord(new ConsumerRecord<>("pedidos", 1, offset, "c2", "{}"));
        }
        for (var registro : consumidor.poll(Duration.ZERO)) {
            if (!(registro.partition() == 0 && registro.offset() == 2)) {
                confirmador.procesado(registro);       // el último de la partición 0 queda sin hacer
            }
        }

        consumidor.rebalance(List.of(P1));
        afirmar(Long.valueOf(2).equals(consumidor.confirmados.get(P0)),
                "al soltar la partición 0 queda confirmado el 2, no " + consumidor.confirmados.get(P0));
        afirmar(consumidor.confirmados.get(P1) == null, "la partición 1 sigue siendo tuya: no la confirmes aún");

        confirmador.onPartitionsLost(List.of(P1));
        afirmar(consumidor.confirmados.get(P1) == null, "una partición perdida no se confirma");
        consumidor.rebalance(List.of());
        afirmar(consumidor.confirmados.get(P1) == null, "lo apuntado de una partición perdida se olvida");

        consumidor.rebalance(List.of(P0));
        consumidor.commitSync(Map.of(P0, new OffsetAndMetadata(10)));   // otro miembro avanzó
        consumidor.rebalance(List.of());
        afirmar(Long.valueOf(10).equals(consumidor.confirmados.get(P0)),
                "has vuelto a confirmar algo antiguo de la partición 0: olvídalo al soltarla");
    }

    public static void main(String[] args) {
        try {
            comprobar();
        } catch (UnsupportedOperationException e) {
            System.out.println("Sin resolver: " + e.getMessage());
            System.exit(1);
        } catch (AssertionError e) {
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
