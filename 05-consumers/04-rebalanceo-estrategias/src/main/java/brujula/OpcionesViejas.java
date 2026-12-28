package brujula;

import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

public class OpcionesViejas {

    public static void main(String[] args) {
        var opciones = Map.of(
                "session.timeout.ms", "30000",
                "heartbeat.interval.ms", "3000",
                "partition.assignment.strategy",
                "org.apache.kafka.clients.consumer.CooperativeStickyAssignor");

        for (var opcion : List.of("session.timeout.ms", "heartbeat.interval.ms",
                "partition.assignment.strategy")) {
            var props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                    System.getenv()
                            .getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
            props.put(ConsumerConfig.GROUP_ID_CONFIG, "opciones-viejas");
            props.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer");
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                    StringDeserializer.class);
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                    StringDeserializer.class);
            props.put(opcion, opciones.get(opcion));

            try (var consumer = new KafkaConsumer<String, String>(props)) {
                System.out.println("Consumidor creado");
            } catch (Exception e) {
                System.out.println(e.getClass().getSimpleName() + ": " + e.getMessage());
            }
        }
    }
}
