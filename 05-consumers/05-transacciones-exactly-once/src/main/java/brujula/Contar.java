package brujula;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

public class Contar {

    public static void main(String[] args) {
        var topic = args[0];
        for (var nivel : List.of("read_uncommitted", "read_committed")) {
            var props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                    System.getenv()
                            .getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                    StringDeserializer.class);
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                    StringDeserializer.class);
            props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, nivel);

            try (var consumer = new KafkaConsumer<String, String>(props)) {
                var particiones = consumer.partitionsFor(topic).stream()
                        .map(p -> new TopicPartition(topic, p.partition()))
                        .toList();
                consumer.assign(particiones);
                consumer.seekToBeginning(particiones);
                var fin = consumer.endOffsets(particiones);
                var claves = new HashSet<String>();
                long mensajes = 0;
                while (particiones.stream()
                        .anyMatch(p -> consumer.position(p) < fin.get(p))) {
                    for (var registro : consumer.poll(Duration.ofSeconds(1))) {
                        mensajes++;
                        claves.add(registro.key());
                    }
                }
                System.out.printf("%-16s  %d mensajes, %d pedidos distintos%n",
                        nivel, mensajes, claves.size());
            }
        }
    }
}
