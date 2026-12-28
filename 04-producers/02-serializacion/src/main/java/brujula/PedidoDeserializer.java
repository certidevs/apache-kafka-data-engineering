package brujula;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import tools.jackson.core.JacksonException;

public class PedidoDeserializer implements Deserializer<Pedido> {

    @Override
    public Pedido deserialize(String topic, byte[] bytes) {
        if (bytes == null) {
            return null;
        }
        try {
            return Pedido.JSON.readValue(bytes, Pedido.class);
        } catch (JacksonException e) {
            throw new SerializationException("No se pudo leer el pedido", e);
        }
    }
}
