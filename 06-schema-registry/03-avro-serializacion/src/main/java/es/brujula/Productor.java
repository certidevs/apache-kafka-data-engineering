package es.brujula;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Properties;

public class Productor {
    private static final ObjectMapper JSON = new ObjectMapper();

    static Pedido aPedido(String texto) throws IOException {
        JsonNode p = JSON.readTree(texto);
        var lineas = new ArrayList<Linea>();
        for (JsonNode l : p.get("lineas")) {
            lineas.add(Linea.newBuilder()
                    .setProductoId(l.get("producto_id").asInt())
                    .setUnidades(l.get("unidades").asInt())
                    .setPrecio(importe(l.get("precio")))
                    .setDescuento(importe(l.get("descuento")))
                    .build());
        }
        return Pedido.newBuilder()
                .setPedidoId(p.get("pedido_id").asInt())
                .setClienteId(p.get("cliente_id").asInt())
                .setFecha(OffsetDateTime.parse(p.get("fecha").asText()).toInstant())
                .setCanal(Canal.valueOf(p.get("canal").asText()))
                .setEstado(p.get("estado").asText())
                .setLineas(lineas)
                .setTotal(importe(p.get("total")))
                .build();
    }

    private static BigDecimal importe(JsonNode nodo) {
        return new BigDecimal(nodo.asText()).setScale(2);
    }

    public static void main(String[] args) throws IOException {
        var props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("key.serializer", StringSerializer.class);
        props.put("value.serializer", KafkaAvroSerializer.class);
        props.put("schema.registry.url", "http://localhost:8081");
        props.put("avro.remove.java.properties", true);

        int enviados = 0;
        try (var productor = new KafkaProducer<String, Pedido>(props)) {
            for (String linea : Files.readAllLines(Path.of("datos/pedidos.txt"))) {
                String[] partes = linea.split("\\|", 2);
                var mensaje = new ProducerRecord<>(
                        "pedidos", partes[0], aPedido(partes[1]));
                productor.send(mensaje, (metadatos, error) -> {
                    if (error != null) {
                        error.printStackTrace();
                    }
                });
                enviados++;
            }
        }
        System.out.println(enviados + " pedidos enviados");
    }
}
