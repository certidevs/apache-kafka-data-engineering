package es.brujula;

import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class Consumidor {
    public static void main(String[] args) {
        var props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("group.id", "almacen-java");
        props.put("auto.offset.reset", "earliest");
        props.put("enable.auto.commit", false);
        props.put("key.deserializer", StringDeserializer.class);
        props.put("value.deserializer", KafkaAvroDeserializer.class);
        props.put("schema.registry.url", "http://localhost:8081");
        props.put("specific.avro.reader", args.length == 0);

        try (var consumidor = new KafkaConsumer<String, Object>(props)) {
            consumidor.subscribe(List.of("pedidos"));
            var mensajes = consumidor.poll(Duration.ofSeconds(1));
            while (mensajes.isEmpty()) {
                mensajes = consumidor.poll(Duration.ofSeconds(1));
            }
            Object valor = mensajes.iterator().next().value();
            System.out.println("Ha llegado: " + valor.getClass().getName());
            if (valor instanceof Pedido pedido) {
                System.out.println(pedido.getPedidoId() + " " + pedido.getTotal()
                        + " " + pedido.getFecha());
            } else {
                var generico = (GenericRecord) valor;
                System.out.println("total es un "
                        + generico.get("total").getClass().getSimpleName());
            }
        }
    }
}
