package es.brujula;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

public class Opcionales {
    public static void main(String[] args) throws IOException {
        String linea = Files.readAllLines(Path.of("datos/pedidos.txt")).getFirst();
        Pedido pedido = Productor.aPedido(linea.split("\\|", 2)[1]);
        System.out.println("Sin decir nada: cupon=" + pedido.getCupon()
                + ", moneda=" + pedido.getMoneda());

        probar("cupon=null", Pedido.newBuilder(pedido).setCupon(null).build());
        probar("moneda=null", Pedido.newBuilder(pedido).setMoneda(null).build());
    }

    private static void probar(String caso, Pedido pedido) {
        try {
            pedido.toByteBuffer();
            System.out.println(caso + ": se serializa");
        } catch (IOException | RuntimeException error) {
            System.out.println(caso + ": " + error.getMessage());
        }
    }
}
