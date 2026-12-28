package brujula;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

public class CosteCommit {

    public static void main(String[] args) {
        for (var forma : List.of("cada mensaje", "cada lote")) {
            var props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                    System.getenv()
                            .getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
            props.put(ConsumerConfig.GROUP_ID_CONFIG, "coste-" + forma.replace(' ', '-'));
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                    StringDeserializer.class);
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                    StringDeserializer.class);
            props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
            props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);

            var particion = new TopicPartition("pedidos", 0);
            try (var consumer = new KafkaConsumer<String, String>(props)) {
                consumer.assign(List.of(particion));
                consumer.seek(particion, 0);
                int leidos = 0;
                long inicio = System.nanoTime();
                while (leidos < 1000) {
                    var lote = consumer.poll(Duration.ofSeconds(1));
                    for (var registro : lote) {
                        leidos++;
                        if (forma.equals("cada mensaje")) {
                            consumer.commitSync(Map.of(particion,
                                    new OffsetAndMetadata(registro.offset() + 1)));
                        }
                    }
                    if (forma.equals("cada lote") && !lote.isEmpty()) {
                        consumer.commitSync(lote.nextOffsets());
                    }
                }
                double segundos = (System.nanoTime() - inicio) / 1e9;
                System.out.printf("Confirmar %-12s %d pedidos en %.1f s%n",
                        forma, leidos, segundos);
            }
        }
    }
}
