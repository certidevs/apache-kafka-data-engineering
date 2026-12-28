package brujula;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.List;
import tools.jackson.databind.cfg.DateTimeFeature;
import tools.jackson.databind.json.JsonMapper;

public record Pedido(
        @JsonProperty("pedido_id") long pedidoId,
        @JsonProperty("cliente_id") int clienteId,
        OffsetDateTime fecha,
        String canal,
        String estado,
        List<Linea> lineas,
        @JsonFormat(shape = JsonFormat.Shape.STRING) BigDecimal total) {

    public record Linea(
            @JsonProperty("producto_id") int productoId,
            int unidades,
            @JsonFormat(shape = JsonFormat.Shape.STRING) BigDecimal precio,
            @JsonFormat(shape = JsonFormat.Shape.STRING) BigDecimal descuento) {
    }

    static final JsonMapper JSON = JsonMapper.builder()
            .disable(DateTimeFeature.ADJUST_DATES_TO_CONTEXT_TIME_ZONE)
            .build();
}
