package brujula;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

public class TresAcks {

    public static void main(String[] args) throws InterruptedException {
        for (var acks : List.of("0", "1", "all")) {
            var props = new Properties();
            props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, System.getenv().getOrDefault(
                    "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9093,localhost:9094"));
            props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            props.put(ProducerConfig.ACKS_CONFIG, acks);
            // Sin idempotencia, para comparar solo acks
            props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
            props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
            props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 12_000);

            var productor = new KafkaProducer<String, String>(props);
            try {
                var registro = new ProducerRecord<>("pedidos", "24", "enviado con acks=" + acks);
                var datos = productor.send(registro).get();
                System.out.printf("acks=%s: sin error, offset %d%n", acks, datos.offset());
            } catch (ExecutionException e) {
                System.out.printf("acks=%s: error, %s%n", acks, e.getCause().getClass().getSimpleName());
            } finally {
                productor.close(Duration.ofSeconds(1));
            }
        }
    }
}
