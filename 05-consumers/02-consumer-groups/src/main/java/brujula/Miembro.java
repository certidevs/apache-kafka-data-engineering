package brujula;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

public class Miembro {

    public static void main(String[] args) throws InterruptedException {
        var grupo = args[0];
        var nombre = args[1];
        // milisegundos que cuesta preparar cada pedido
        int pausa = Integer.parseInt(System.getenv().getOrDefault("PAUSA_MS", "0"));

        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        props.put(ConsumerConfig.GROUP_ID_CONFIG, grupo);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, nombre); // se ve en las herramientas
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);

        var consumer = new KafkaConsumer<String, String>(props);
        var principal = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                principal.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));

        long leidos = 0;
        try {
            consumer.subscribe(List.of("pedidos"), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> particiones) {
                    System.out.println(nombre + ": me tocan " + particiones);
                }

                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> particiones) {
                }
            });
            while (true) {
                var lote = consumer.poll(Duration.ofMillis(500));
                for (var pedido : lote) {
                    Thread.sleep(pausa);
                }
                leidos += lote.count();
            }
        } catch (WakeupException e) {
            // parada pedida con Ctrl+C
        } finally {
            consumer.close();
            System.out.println(nombre + ": " + leidos + " pedidos leídos");
        }
    }
}
