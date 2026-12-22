-- Example preparation for the experimental logical-decoding prototype.
-- Run in the disposable database before creating the replication slot.
CREATE EXTENSION pg_change_tracking;

CREATE TABLE public.products (
    id integer PRIMARY KEY,
    name text
);
INSERT INTO public.products VALUES (1, 'Mouse'), (2, 'Keyboard');

-- Registers metadata and typed change functions without creating row triggers.
SELECT change_tracking.enable_logical('public.products');

-- Explicit publication: only application tables, all columns, including TRUNCATE.
CREATE PUBLICATION pgct_example_pub FOR TABLE public.products;
