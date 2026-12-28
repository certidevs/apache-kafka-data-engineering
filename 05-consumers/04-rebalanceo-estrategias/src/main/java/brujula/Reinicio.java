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

public class Reinicio {

    static final long INICIO = System.currentTimeMillis();
    static volatile boolean terminando = false;

    static void anota(String quien, String que) {
        if (!terminando) {
            double s = (System.currentTimeMillis() - INICIO) / 1000.0;
            System.out.printf("%5.1f s  %s %s%n", s, quien, que);
        }
    }

    // arranca un consumidor y devuelve el interruptor que lo apaga
    static AtomicBoolean arranca(String nombre, boolean fijo, List<Thread> hilos) {
        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        props.put(ConsumerConfig.GROUP_ID_CONFIG,
                fijo ? "reinicio-fijo" : "reinicio-normal");
        props.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        if (fijo) {
            props.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, "almacen-" + nombre);
        }
        var encendido = new AtomicBoolean(true);
        var hilo = new Thread(() -> {
            try (var consumer = new KafkaConsumer<String, String>(props)) {
                consumer.subscribe(List.of("pedidos"), new ConsumerRebalanceListener() {
                    @Override
                    public void onPartitionsRevoked(
                            Collection<TopicPartition> particiones) {
                        anota(nombre, "suelta " + particiones);
                    }

                    @Override
                    public void onPartitionsAssigned(
                            Collection<TopicPartition> particiones) {
                        anota(nombre, "recibe " + particiones);
                    }
                });
                while (encendido.get()) {
                    consumer.poll(Duration.ofMillis(200));
                }
            } catch (KafkaException e) {
                // close() falla si al cerrar quedaba un aviso por entregar
                anota(nombre, "error: " + e.getMessage());
            }
        });
        hilos.add(hilo);
        hilo.start();
        return encendido;
    }

    public static void main(String[] args) throws InterruptedException {
        boolean fijo = args[0].equals("fijo");
        var hilos = new ArrayList<Thread>();
        var a = arranca("A", fijo, hilos);
        Thread.sleep(5_000);
        var b = arranca("B", fijo, hilos);
        Thread.sleep(15_000);
        anota("---", "B se apaga");
        b.set(false);
        hilos.getLast().join();
        Thread.sleep(8_000);
        anota("---", "B vuelve");
        var b2 = arranca("B", fijo, hilos);
        Thread.sleep(20_000);
        terminando = true;
        b2.set(false);
        Thread.sleep(6_000); // A recoge lo de B antes de apagarse
        a.set(false);
        for (var hilo : hilos) {
            hilo.join();
        }
    }
}
