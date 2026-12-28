CREATE TABLE pedidos (
    pedido_id  integer PRIMARY KEY,
    cliente_id integer NOT NULL,
    email      text NOT NULL,
    canal      text NOT NULL,
    estado     text NOT NULL,
    total      numeric(10,2) NOT NULL,
    fecha      timestamptz NOT NULL
);

INSERT INTO pedidos VALUES
    (56271, 787, 'cliente787@example.com', 'App', 'Entregado', 85.80, '2025-12-31 21:43+01'),
    (56272, 223, 'cliente223@example.com', 'Web', 'Entregado', 12.15, '2025-12-31 22:29+01'),
    (56273, 788, 'cliente788@example.com', 'Web', 'Entregado', 127.81, '2025-12-31 23:54+01'),
    (56274, 408, 'cliente408@example.com', 'Tienda', 'Pendiente', 31.85, '2026-01-01 10:15+01');

ALTER TABLE pedidos REPLICA IDENTITY FULL;
