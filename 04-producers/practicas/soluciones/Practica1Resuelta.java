package soluciones;

/*
 * Práctica 1 · Un carril rápido para los pedidos VIP
 *
 * La partición 0 del topic es para los clientes VIP (claves que empiezan por "VIP-"), que
 * así tienen su propio consumidor. El resto de claves se reparte entre las demás particiones,
 * y la misma clave va siempre a la misma partición. Un pedido sin clave no puede entrar
 * en el carril rápido. Completa partition().
 *
 * No necesitas Kafka: MockProducer guarda lo que se envía.
 * Ejecuta:  cd 04-producers/practicas && mvn -q compile exec:exec -Dmain=soluciones.Practica1Resuelta
 */
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Utils;

public class Practica1Resuelta {

    public static class CarrilVip implements Partitioner {

        @Override
        public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes,
                             Cluster cluster) {
            int particiones = cluster.partitionsForTopic(topic).size();
            if (key != null && key.toString().startsWith("VIP-")) {
                return 0;
            }
            if (keyBytes == null) {
                return 1;
            }
            return 1 + Utils.toPositive(Utils.murmur2(keyBytes)) % (particiones - 1);
        }

        @Override
        public void close() {
        }

        @Override
        public void configure(Map<String, ?> configs) {
        }
    }

    static Cluster clusterDe(int particiones) {
        var nodo = new Node(1, "localhost", 9092);
        var lista = new ArrayList<PartitionInfo>();
        for (int p = 0; p < particiones; p++) {
            lista.add(new PartitionInfo("pedidos", p, nodo, new Node[] {nodo}, new Node[] {nodo}));
        }
        return new Cluster("practica", java.util.List.of(nodo), lista, java.util.Set.of(), java.util.Set.of());
    }

    static int particion(CarrilVip carril, Cluster cluster, String clave) {
        var bytes = clave == null ? null : clave.getBytes(StandardCharsets.UTF_8);
        return carril.partition("pedidos", clave, bytes, "{}", "{}".getBytes(StandardCharsets.UTF_8), cluster);
    }

    static void comprobar() {
        var carril = new CarrilVip();
        var cluster = clusterDe(6);
        var usadas = new HashSet<Integer>();
        var destino = new HashMap<String, Integer>();
        for (int n = 1; n <= 500; n++) {
            var clave = "cliente-" + n;
            var p = particion(carril, cluster, clave);
            afirmar(p >= 1 && p <= 5, clave + " va a la partición " + p + ": las normales son de la 1 a la 5");
            usadas.add(p);
            destino.put(clave, p);
        }
        afirmar(usadas.size() == 5, "con 500 clientes se usan las cinco particiones normales, no " + usadas);
        destino.forEach((clave, p) -> afirmar(particion(carril, cluster, clave) == p,
                "la clave " + clave + " cambia de partición entre dos envíos"));
        afirmar(particion(carril, cluster, "VIP-7") == 0, "VIP-7 va a la partición 0");
        afirmar(particion(carril, cluster, "VIP-9999") == 0, "VIP-9999 va a la partición 0");
        afirmar(particion(carril, cluster, "cliente-VIP-7") != 0, "solo cuentan las claves que empiezan por VIP-");
        afirmar(particion(carril, cluster, null) != 0, "sin clave no se entra en el carril rápido");
        var dos = particion(carril, clusterDe(2), "cliente-3");
        afirmar(dos == 1, "con dos particiones, las normales van todas a la 1, no a la " + dos);

        try (var productor = new MockProducer<>(cluster, true, carril,
                new StringSerializer(), new StringSerializer())) {
            productor.send(new ProducerRecord<>("pedidos", "VIP-1", "urgente"));
            productor.send(new ProducerRecord<>("pedidos", "cliente-1", "normal"));
            afirmar(productor.history().size() == 2, "se envían los dos pedidos");
        }
    }

    public static void main(String[] args) {
        try {
            comprobar();
        } catch (UnsupportedOperationException e) {
            System.out.println("Sin resolver: " + e.getMessage());
            System.exit(1);
        } catch (AssertionError | ArithmeticException e) {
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
