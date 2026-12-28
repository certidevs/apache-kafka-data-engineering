package brujula;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

public class EnviarObjeto {

    public static void main(String[] args)
            throws IOException, InterruptedException, ExecutionException {
        var props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, PedidoSerializer.class);

        var partes = Files.readAllLines(Path.of("datos/pedidos.txt")).get(0).split("\\|", 2);
        Pedido pedido = Pedido.JSON.readValue(partes[1], Pedido.class);

        try (var productor = new KafkaProducer<String, Pedido>(props)) {
            var datos = productor.send(
                    new ProducerRecord<>("pedidos", partes[0], pedido)).get();
            System.out.printf("Enviado el pedido %d a la partición %d, offset %d%n",
                    pedido.pedidoId(), datos.partition(), datos.offset());
        }
    }
}
