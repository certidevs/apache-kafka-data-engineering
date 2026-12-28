CREATE TABLE pedidos (
    pedido_id  integer PRIMARY KEY,
    cliente_id integer NOT NULL,
    canal      text NOT NULL,
    estado     text NOT NULL,
    total      numeric(10,2) NOT NULL,
    fecha      timestamptz NOT NULL
);

INSERT INTO pedidos VALUES
    (56271, 787, 'App', 'Entregado', 85.80, '2025-12-31 21:43+01'),
    (56272, 223, 'Web', 'Entregado', 12.15, '2025-12-31 22:29+01'),
    (56273, 788, 'Web', 'Entregado', 127.81, '2025-12-31 23:54+01');
