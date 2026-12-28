package brujula;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

public class Tienda {

    public static void main(String[] args) throws IOException, InterruptedException {
        var props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        var lineas = Files.readAllLines(Path.of("datos/pedidos.txt"));
        try (var productor = new KafkaProducer<String, String>(props)) {
            while (true) { // la tienda no cierra
                for (var linea : lineas) {
                    var partes = linea.split("\\|", 2); // cliente y pedido
                    productor.send(new ProducerRecord<>("pedidos", partes[0], partes[1]));
                    Thread.sleep(10);
                }
            }
        }
    }
}
