package brujula;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.serialization.StringDeserializer;

public class PorParticion {

    public static void main(String[] args) {
        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "por-particion");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        try (var consumer = new KafkaConsumer<String, String>(props)) {
            consumer.subscribe(List.of("pedidos"));
            int vueltas = 0;
            while (vueltas < 6) {
                var lote = consumer.poll(Duration.ofSeconds(1));
                for (var particion : lote.partitions()) {
                    long ultimo = lote.records(particion).getLast().offset();
                    consumer.commitSync(
                            Map.of(particion, new OffsetAndMetadata(ultimo + 1)));
                    var confirmado = consumer.committed(Set.of(particion)).get(particion);
                    System.out.println(particion + ": último procesado " + ultimo
                            + ", confirmado " + confirmado.offset());
                }
                if (!lote.isEmpty()) {
                    vueltas++;
                }
            }
        }
    }
}
