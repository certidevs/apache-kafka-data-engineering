package brujula;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

public class LeerComoLong {

    public static void main(String[] args) {
        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, LongDeserializer.class);

        var particion = new TopicPartition("pedidos", 1);
        try (var consumidor = new KafkaConsumer<String, Long>(props)) {
            consumidor.assign(List.of(particion));
            consumidor.seekToBeginning(List.of(particion));
            for (int intento = 1; intento <= 2; intento++) {
                try {
                    consumidor.poll(Duration.ofSeconds(5));
                } catch (RecordDeserializationException e) {
                    System.out.printf("Intento %d: falla el offset %d. %s%n",
                            intento, e.offset(), e.getCause().getMessage());
                }
            }
        }
    }
}
