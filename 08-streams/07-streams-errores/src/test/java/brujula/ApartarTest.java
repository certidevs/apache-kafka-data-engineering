package brujula;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;

import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;

class ApartarTest {

    @Test
    void unPedidoSinClienteSeApartaYElSiguientePasa() {
        try (var driver = new TopologyTestDriver(Importes.topologia(), Apartar.propiedades())) {
            var pedidos = driver.createInputTopic("pedidos", new StringSerializer(), new StringSerializer());
            var importes = driver.createOutputTopic("importes",
                    new StringDeserializer(), new StringDeserializer());
            var apartados = driver.createOutputTopic("pedidos-apartados",
                    new StringDeserializer(), new StringDeserializer());

            pedidos.pipeInput("884", "{\"total\": \"398.85\"}");
            pedidos.pipeInput("24", "{\"cliente_id\": 24, \"total\": \"60.00\"}");

            assertEquals(List.of("60.00"), importes.readValuesToList());
            var apartado = apartados.readRecord();
            assertEquals("884", apartado.key());
            var mensaje = apartado.headers().lastHeader("__streams.errors.message").value();
            assertEquals("pedido sin cliente_id", new String(mensaje, UTF_8));
        }
    }
}
