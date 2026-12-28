package brujula;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

public class LeerPedidos {

    public static void main(String[] args) {
        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, PedidoDeserializer.class);

        var particion = new TopicPartition("pedidos", 1);
        try (var consumidor = new KafkaConsumer<String, Pedido>(props)) {
            consumidor.assign(List.of(particion));
            consumidor.seekToBeginning(List.of(particion));
            long fin = consumidor.endOffsets(List.of(particion)).get(particion);

            while (consumidor.position(particion) < fin) {
                for (var registro : consumidor.poll(Duration.ofSeconds(1))) {
                    Pedido pedido = registro.value();
                    System.out.printf("offset %d: cliente %d, total %s, fecha %s%n",
                            registro.offset(), pedido.clienteId(),
                            pedido.total(), pedido.fecha());
                }
            }
        }
    }
}
