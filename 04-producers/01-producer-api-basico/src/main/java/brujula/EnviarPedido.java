package brujula;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

public class EnviarPedido {

    public static void main(String[] args) throws IOException {
        var props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        // Cuánto puede bloquearse send(): 60 segundos si no lo cambias
        var maxBloqueo = args.length > 0 ? args[0] : "60000";
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, maxBloqueo);

        var lineas = Files.readAllLines(Path.of("datos/pedidos.txt"));

        try (var productor = new KafkaProducer<String, String>(props)) {
            var inicio = System.currentTimeMillis();
            for (var linea : lineas.subList(0, 3)) {
                var partes = linea.split("\\|", 2);
                var registro = new ProducerRecord<>("pedidos", partes[0], partes[1]);

                productor.send(registro, (datos, error) -> {
                    if (error != null) {
                        System.out.println("  callback: " + error.getMessage());
                    } else {
                        System.out.printf("  callback: cliente %s, partición %d, offset %d, hilo %s%n",
                                registro.key(), datos.partition(), datos.offset(),
                                Thread.currentThread().getName());
                    }
                });
                System.out.printf("send() del cliente %s ha vuelto a los %d ms%n",
                        registro.key(), System.currentTimeMillis() - inicio);
            }
        }
    }
}
