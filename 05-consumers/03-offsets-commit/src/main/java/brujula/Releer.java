package brujula;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

public class Releer {

    public static void main(String[] args) {
        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        var particion = new TopicPartition("pedidos", 0);
        try (var consumer = new KafkaConsumer<String, String>(props)) {
            consumer.assign(List.of(particion));
            consumer.seek(particion, 2467); // salta a este offset
            var lote = consumer.poll(Duration.ofSeconds(5));
            for (var registro : lote) {
                System.out.println(
                        "offset " + registro.offset() + ", cliente " + registro.key());
            }
            System.out.println("siguiente posición: " + consumer.position(particion));
        }
    }
}
