package brujula;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.TreeMap;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import tools.jackson.databind.json.JsonMapper;

public class VentasPorCanal {

    public static void main(String[] args) {
        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "ventas-por-canal");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        var json = new JsonMapper();
        var ventas = new TreeMap<String, BigDecimal>();
        var consumer = new KafkaConsumer<String, String>(props);

        var principal = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();    // saca al hilo principal de poll()
            try {
                principal.join(); // y espera a que cierre
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));

        int pedidos = 0;
        int vuelta = 0;
        try {
            consumer.subscribe(List.of("pedidos"));
            while (true) {
                ConsumerRecords<String, String> lote = consumer.poll(Duration.ofSeconds(1));
                if (lote.isEmpty()) {
                    continue;
                }
                for (var registro : lote) {
                    var pedido = json.readTree(registro.value());
                    var total = new BigDecimal(pedido.get("total").asString());
                    ventas.merge(pedido.get("canal").asString(), total, BigDecimal::add);
                }
                pedidos += lote.count();
                System.out.printf("poll %2d: %3d registros de %s (total %d)%n",
                        ++vuelta, lote.count(), lote.partitions(), pedidos);
            }
        } catch (WakeupException e) {
            System.out.println("Parada pedida: termino el bucle");
        } finally {
            consumer.close();
            ventas.forEach((canal, total) ->
                    System.out.printf("%-6s %12s%n", canal, total));
            System.out.println("Consumidor cerrado tras " + pedidos + " pedidos");
        }
    }
}
