package brujula;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

public class Rebalanceo {

    static final long INICIO = System.currentTimeMillis();
    static final List<AtomicBoolean> INTERRUPTORES = new ArrayList<>();
    static final List<Thread> HILOS = new ArrayList<>();
    static volatile boolean terminando = false;

    static void anota(String quien, String que) {
        if (!terminando) { // lo que pasa al apagarlos no interesa
            double s = (System.currentTimeMillis() - INICIO) / 1000.0;
            System.out.printf("%5.1f s  %s %s%n", s, quien, que);
        }
    }

    // un consumidor en su hilo; pausa: milisegundos que tarda en cada pedido
    static void miembro(String nombre, String protocolo, int pausa) {
        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        // un grupo nuevo en cada ejecución
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "rebalanceo-" + protocolo + "-" + INICIO);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, nombre);
        props.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, protocolo);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);

        var encendido = new AtomicBoolean(true);
        var hilo = new Thread(() -> {
            try (var consumer = new KafkaConsumer<String, String>(props)) {
                consumer.subscribe(List.of("pedidos"), new ConsumerRebalanceListener() {
                    @Override
                    public void onPartitionsRevoked(
                            Collection<TopicPartition> particiones) {
                        consumer.commitSync(); // lo hecho queda confirmado antes de soltar
                        anota(nombre, "suelta " + particiones);
                    }

                    @Override
                    public void onPartitionsAssigned(
                            Collection<TopicPartition> particiones) {
                        anota(nombre,
                            "recibe " + particiones + ", tiene " + consumer.assignment());
                    }

                    @Override
                    public void onPartitionsLost(Collection<TopicPartition> particiones) {
                        // ya son de otro: no confirma
                        anota(nombre, "ha perdido " + particiones);
                    }
                });
                while (encendido.get()) {
                    var lote = consumer.poll(Duration.ofMillis(200));
                    for (var pedido : lote) {
                        Thread.sleep(pausa);
                    }
                    if (!lote.isEmpty()) {
                        consumer.commitAsync(); // rápido; el definitivo va al soltar
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (KafkaException e) {
                // close() falla si al cerrar quedaba un aviso por entregar
                anota(nombre, "error: " + e.getMessage());
            }
        });
        INTERRUPTORES.add(encendido);
        HILOS.add(hilo);
        hilo.start();
    }

    public static void main(String[] args) throws InterruptedException {
        var protocolo = args[0]; // classic o consumer
        miembro("A", protocolo, 20);
        Thread.sleep(10_000);
        anota("---", "entra B, que va despacio");
        miembro("B", protocolo, 100);
        Thread.sleep(25_000);
        anota("---", "entra C");
        miembro("C", protocolo, 20);
        Thread.sleep(25_000);

        terminando = true;
        // de uno en uno, el último primero
        for (var interruptor : INTERRUPTORES.reversed()) {
            interruptor.set(false);
            Thread.sleep(6_000);
        }
        for (var hilo : HILOS) {
            hilo.join();
        }
    }
}
