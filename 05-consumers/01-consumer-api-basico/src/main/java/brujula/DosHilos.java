package brujula;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

public class DosHilos {

    public static void main(String[] args) throws InterruptedException {
        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "dos-hilos");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        try (var consumer = new KafkaConsumer<String, String>(props)) {
            consumer.subscribe(List.of("pedidos"));
            var otro = new Thread(() -> {
                try {
                    Thread.sleep(3_000);
                    consumer.assignment(); // otro hilo toca el consumidor
                } catch (Exception e) {
                    System.out.println(
                            e.getClass().getSimpleName() + ": " + e.getMessage());
                }
                consumer.wakeup();         // esto sí se puede hacer desde otro hilo
            });
            otro.start();
            try {
                consumer.poll(Duration.ofSeconds(30));
            } catch (WakeupException e) {
                System.out.println("poll() interrumpido por wakeup()");
            }
            otro.join();
        }
    }
}
