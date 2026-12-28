package esqueleto;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TopologiaTest {

    @TempDir
    Path estado;

    TopologyTestDriver motor;
    TestInputTopic<String, String> pedidos;
    TestOutputTopic<String, String> revisados;
    TestOutputTopic<String, String> errores;

    @BeforeEach
    void arrancar() {
        var configuracion = Configuracion.desde(Map.of("DIRECTORIO_ESTADO", estado.toString()));
        motor = new TopologyTestDriver(Topologia.de(configuracion), configuracion.propiedades());
        pedidos = motor.createInputTopic("pedidos", new StringSerializer(), new StringSerializer());
        revisados = motor.createOutputTopic("pedidos-revisados", new StringDeserializer(), new StringDeserializer());
        errores = motor.createOutputTopic("pedidos.errores", new StringDeserializer(), new StringDeserializer());
    }

    @AfterEach
    void cerrar() {
        motor.close();
    }

    @Test
    void unPedidoCorrectoSaleRevisado() {
        pedidos.pipeInput("24", "{\"pedido_id\": 1, \"total\": 60}");

        assertEquals(List.of("{\"pedido_id\":1,\"total\":60,\"revisado\":true}"), revisados.readValuesToList());
        assertTrue(errores.isEmpty());
    }

    @Test
    void loQueNoSeEntiendeSeApartaYElSiguientePasa() {
        pedidos.pipeInput("1", "{sin cerrar");
        pedidos.pipeInput("2", "[1, 2]");
        pedidos.pipeInput("3", "{\"total\": 5}");
        pedidos.pipeInput("4", "{\"pedido_id\": 4, \"total\": -1}");
        pedidos.pipeInput("5", "{\"pedido_id\": 5, \"total\": 9}");

        assertEquals(List.of("{\"pedido_id\":5,\"total\":9,\"revisado\":true}"), revisados.readValuesToList());
        var apartados = errores.readRecordsToList();
        assertEquals(List.of("1", "2", "3", "4"), apartados.stream().map(r -> r.key()).toList());
        var motivo = apartados.get(2).headers().lastHeader("__streams.errors.message").value();
        assertEquals("falta pedido_id", new String(motivo, UTF_8));
    }

    @Test
    void losBorradosSeIgnoran() {
        pedidos.pipeInput("24", (String) null);

        assertTrue(revisados.isEmpty());
        assertTrue(errores.isEmpty());
    }

    @Test
    void lasVariablesDeEntornoCambianLaConfiguracion() {
        var configuracion = Configuracion.desde(Map.of("TOPIC_ENTRADA", "pagos", "GARANTIA", "exactly_once_v2",
                "HILOS", "4"));

        assertEquals("pagos-revisados", configuracion.salida());
        assertEquals("pagos.errores", configuracion.errores());
        assertEquals("exactly_once_v2", configuracion.propiedades().get("processing.guarantee"));
        assertEquals(4, configuracion.propiedades().get("num.stream.threads"));
    }
}
