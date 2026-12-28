package brujula;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

public class ConsumidorLento {

    public static void main(String[] args) throws InterruptedException {
        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "etiquetas");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 10_000);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG,
                Integer.parseInt(System.getenv().getOrDefault("MAX_POLL_RECORDS", "500")));

        try (var consumer = new KafkaConsumer<String, String>(props)) {
            consumer.subscribe(List.of("pedidos"));
            int vuelta = 0;
            while (vuelta < 2) {
                var lote = consumer.poll(Duration.ofSeconds(1));
                if (lote.isEmpty()) {
                    continue;
                }
                System.out.println("Vuelta " + ++vuelta + ": " + lote.count() + " pedidos");
                for (var particion : lote.partitions()) {
                    var suyos = lote.records(particion);
                    System.out.printf("  %s, offsets %d a %d%n", particion,
                            suyos.getFirst().offset(), suyos.getLast().offset());
                }
                for (var pedido : lote) {
                    Thread.sleep(30); // imprimir la etiqueta
                }
                try {
                    consumer.commitSync();
                    System.out.println("  Confirmado");
                } catch (CommitFailedException e) {
                    System.out.println("  CommitFailedException: " + e.getMessage());
                }
            }
        }
    }
}
