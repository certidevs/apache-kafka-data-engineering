package brujula;

import java.util.Properties;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

public class Reintentos {

    public static void main(String[] args) throws InterruptedException, ExecutionException {
        var idempotente = Boolean.parseBoolean(args[0]);
        var props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, System.getenv().getOrDefault(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9093,localhost:9094"));
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, idempotente);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 3_000);

        try (var productor = new KafkaProducer<String, String>(props)) {
            var valor = "pedido 50001, idempotencia " + idempotente;
            var datos = productor.send(new ProducerRecord<>("reintentos", "24", valor)).get();
            System.out.println("Confirmado en el offset " + datos.offset());
        }
    }
}
