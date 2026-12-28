package brujula;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;
import tools.jackson.core.JacksonException;

public class PedidoSerializer implements Serializer<Pedido> {

    @Override
    public byte[] serialize(String topic, Pedido pedido) {
        if (pedido == null) {
            return null;
        }
        try {
            return Pedido.JSON.writeValueAsBytes(pedido);
        } catch (JacksonException e) {
            throw new SerializationException("No se pudo serializar el pedido", e);
        }
    }
}
