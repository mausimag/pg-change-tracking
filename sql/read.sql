CREATE EXTENSION pg_change_tracking;
SET search_path = pg_catalog;

CREATE FUNCTION public.pgct_expect_error(query text) RETURNS text
LANGUAGE plpgsql AS $$
BEGIN
    EXECUTE query;
    RETURN 'no error';
EXCEPTION WHEN OTHERS THEN
    RETURN SQLSTATE;
END
$$;

CREATE TABLE public.read_matrix (id integer PRIMARY KEY, v text);
CREATE TABLE public.read_sync (
    id integer PRIMARY KEY,
    name text,
    price numeric(8,2)
);
INSERT INTO public.read_sync VALUES
    (1, 'a', 10.00),
    (2, 'b', 20.00),
    (3, 'c', 30.00);
CREATE TABLE public.read_replica (
    id integer PRIMARY KEY,
    name text,
    price numeric(8,2)
);
CREATE TABLE public.read_composite (
    currency varchar(3) COLLATE "C",
    reference_date date,
    v text,
    PRIMARY KEY (currency, reference_date)
);
CREATE TABLE public.read_rls (id integer PRIMARY KEY);
ALTER TABLE public.read_rls ENABLE ROW LEVEL SECURITY;
CREATE ROLE pgct_reader;

SELECT public.pgct_expect_error(
    'SELECT change_tracking.enable(''public.read_rls'')') AS rls_enable;
SELECT public.pgct_expect_error(
    'SELECT change_tracking.min_valid_version(''public.read_rls'')')
    AS min_valid_untracked;
SELECT public.pgct_expect_error(
    'SELECT change_tracking.min_valid_version(''public.missing'')')
    AS min_valid_missing;
SELECT public.pgct_expect_error(
    'SELECT change_tracking.min_valid_version(NULL)') AS min_valid_null;

SELECT change_tracking.enable('public.read_matrix');
SELECT change_tracking.enable('public.read_sync');
SELECT change_tracking.enable('public.read_composite');

SELECT change_tracking.current_version() AS initial_version;
SELECT change_tracking.min_valid_version('public.read_matrix') AS matrix_min,
       change_tracking.min_valid_version('public.read_sync') AS sync_min,
       change_tracking.min_valid_version('public.read_composite') AS composite_min;

INSERT INTO public.read_matrix VALUES (999, 'source-only');
SELECT change_tracking.current_version() AS version_after_source_write;
SELECT count(*) AS changes_after_source_write
FROM change_tracking.changes_1(3);

BEGIN;
INSERT INTO _change_tracking.versions (version)
SELECT generate_series(4, 10);
UPDATE _change_tracking.state SET last_version = 10;
INSERT INTO _change_tracking.track_1
    (id, change_version, change_operation, _pgct_order)
VALUES (1, 4, 'I', 1), (1, 5, 'U', 1), (1, 6, 'D', 1),
       (1, 7, 'I', 1), (1, 8, 'U', 1), (2, 9, 'I', 1),
       (2, 10, 'D', 1);
COMMIT;
SELECT change_tracking.current_version() AS matrix_final_version;

-- Consolidated rows for each checkpoint value.
SELECT v.checkpoint, ct.id, ct.change_version, ct.change_operation
FROM generate_series(3, 10) AS v(checkpoint)
CROSS JOIN LATERAL change_tracking.changes_1(v.checkpoint) AS ct
ORDER BY v.checkpoint, ct.id;

SELECT change_tracking.current_version() AS sync_checkpoint_before;
INSERT INTO public.read_replica SELECT * FROM public.read_sync;

BEGIN;
INSERT INTO public.read_sync VALUES (4, 'd', 40.00);
UPDATE public.read_sync SET price = 11.00 WHERE id = 1;
UPDATE public.read_sync SET price = 12.00 WHERE id = 1;
DELETE FROM public.read_sync WHERE id = 2;
UPDATE public.read_sync SET name = 'cc' WHERE id = 3;
INSERT INTO _change_tracking.versions (version)
SELECT generate_series(11, 15);
UPDATE _change_tracking.state SET last_version = 15;
INSERT INTO _change_tracking.track_2
    (id, change_version, change_operation, _pgct_order)
VALUES (4, 11, 'I', 1), (1, 12, 'U', 1), (1, 13, 'U', 1),
       (2, 14, 'D', 1), (3, 15, 'U', 1);
COMMIT;
SELECT change_tracking.current_version() AS sync_current_version;

BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY;
SELECT change_tracking.current_version() AS rr_version;
SELECT ct.id, ct.change_version, ct.change_operation, s.name, s.price
FROM change_tracking.changes_2(10) AS ct
LEFT JOIN public.read_sync AS s ON s.id = ct.id
ORDER BY ct.id;
COMMIT;

-- Replica sync, bidirectional comparison, and idempotent replay.
INSERT INTO public.read_replica (id, name, price)
SELECT ct.id, s.name, s.price
FROM change_tracking.changes_2(10) AS ct
JOIN public.read_sync AS s ON s.id = ct.id
WHERE ct.change_operation IN ('I', 'U')
ON CONFLICT (id) DO UPDATE
SET name = EXCLUDED.name, price = EXCLUDED.price;
DELETE FROM public.read_replica AS r
WHERE EXISTS (
    SELECT 1
    FROM change_tracking.changes_2(10) AS ct
    WHERE ct.id = r.id AND ct.change_operation = 'D'
);

SELECT 'missing_in_replica' AS direction, id, name, price
FROM (
    SELECT id, name, price FROM public.read_sync
    EXCEPT
    SELECT id, name, price FROM public.read_replica
) missing
UNION ALL
SELECT 'extra_in_replica', id, name, price
FROM (
    SELECT id, name, price FROM public.read_replica
    EXCEPT
    SELECT id, name, price FROM public.read_sync
) extra
ORDER BY direction, id;

INSERT INTO public.read_replica (id, name, price)
SELECT ct.id, s.name, s.price
FROM change_tracking.changes_2(10) AS ct
JOIN public.read_sync AS s ON s.id = ct.id
WHERE ct.change_operation IN ('I', 'U')
ON CONFLICT (id) DO UPDATE
SET name = EXCLUDED.name, price = EXCLUDED.price;
DELETE FROM public.read_replica AS r
WHERE EXISTS (
    SELECT 1
    FROM change_tracking.changes_2(10) AS ct
    WHERE ct.id = r.id AND ct.change_operation = 'D'
);

SELECT 'missing_in_replica' AS direction, id, name, price
FROM (
    SELECT id, name, price FROM public.read_sync
    EXCEPT
    SELECT id, name, price FROM public.read_replica
) missing
UNION ALL
SELECT 'extra_in_replica', id, name, price
FROM (
    SELECT id, name, price FROM public.read_replica
    EXCEPT
    SELECT id, name, price FROM public.read_sync
) extra
ORDER BY direction, id;

SELECT change_tracking.current_version() AS sync_checkpoint_after;
SELECT count(*) AS sync_changes_after_checkpoint
FROM change_tracking.changes_2(15);

-- Composite key, collation, and typed row metadata.
BEGIN;
INSERT INTO public.read_composite VALUES ('br', '2026-01-01', 'x');
INSERT INTO _change_tracking.versions (version) VALUES (16);
UPDATE _change_tracking.state SET last_version = 16;
INSERT INTO _change_tracking.track_3
    (currency, reference_date, change_version, change_operation, _pgct_order)
VALUES ('br', '2026-01-01', 16, 'I', 1);
COMMIT;
SELECT change_tracking.current_version() AS composite_insert_version;
BEGIN;
UPDATE public.read_composite
SET currency = 'us'
WHERE currency = 'br' AND reference_date = '2026-01-01';
INSERT INTO _change_tracking.versions (version) VALUES (17);
UPDATE _change_tracking.state SET last_version = 17;
INSERT INTO _change_tracking.track_3
    (currency, reference_date, change_version, change_operation, _pgct_order)
VALUES ('br', '2026-01-01', 17, 'D', 1),
       ('us', '2026-01-01', 17, 'I', 2);
COMMIT;
SELECT change_tracking.current_version() AS composite_key_update_version;
SELECT currency, reference_date, change_version, change_operation
FROM change_tracking.changes_3(16)
ORDER BY currency, reference_date;
SELECT currency, pg_collation_for(currency) AS collation
FROM change_tracking.changes_3(16)
ORDER BY currency;
SELECT a.attname,
       pg_catalog.format_type(a.atttypid, a.atttypmod) AS type,
       CASE
           WHEN a.attcollation = 0 THEN NULL
           ELSE (SELECT co.collname FROM pg_collation co
                 WHERE co.oid = a.attcollation)
       END AS collation
FROM pg_attribute a
WHERE a.attrelid = '_change_tracking.changes_3_row'::regclass
  AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attnum;

SELECT public.pgct_expect_error(
    'SELECT * FROM change_tracking.changes_1(0)') AS expired_checkpoint;
SELECT public.pgct_expect_error(
    'SELECT * FROM change_tracking.changes_1(18)') AS future_checkpoint;
SELECT public.pgct_expect_error(
    'SELECT * FROM change_tracking.changes_1(-1)') AS negative_checkpoint;
SELECT public.pgct_expect_error(
    'SELECT * FROM change_tracking.changes_1(NULL)') AS null_checkpoint;

SET ROLE pgct_reader;
SELECT change_tracking.current_version() AS reader_current_version;
SELECT public.pgct_expect_error(
    'SELECT * FROM change_tracking.changes_1(3)') AS unauthorized_changes;
SELECT public.pgct_expect_error(
    'SELECT change_tracking.min_valid_version(''public.read_matrix'')')
    AS unauthorized_min_valid;
RESET ROLE;

GRANT SELECT ON public.read_matrix TO pgct_reader;
SET ROLE pgct_reader;
SELECT id, change_version, change_operation
FROM change_tracking.changes_1(3)
ORDER BY id;
SELECT change_tracking.min_valid_version('public.read_matrix') AS readable_min;
SELECT id, change_version, change_operation
FROM change_tracking.changes_1(9)
ORDER BY id;
RESET ROLE;

SELECT change_tracking.disable('public.read_matrix');
SELECT change_tracking.disable('public.read_sync');
SELECT change_tracking.disable('public.read_composite');

SELECT count(*) AS tracked FROM change_tracking.tracked_relations;
SELECT count(*) AS source_triggers
FROM pg_trigger t
WHERE NOT t.tgisinternal
  AND t.tgrelid IN ('public.read_matrix'::regclass,
                    'public.read_sync'::regclass,
                    'public.read_composite'::regclass);
SELECT count(*) AS tracking_functions
FROM pg_proc p
JOIN pg_namespace n ON n.oid = p.pronamespace
WHERE n.nspname IN ('change_tracking', '_change_tracking')
  AND p.proname LIKE 'changes_%';
SELECT count(*) AS tracking_row_types
FROM pg_type t
JOIN pg_namespace n ON n.oid = t.typnamespace
WHERE n.nspname = '_change_tracking' AND t.typname LIKE 'changes_%_row';
SELECT count(*) AS aux_tables
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = '_change_tracking' AND c.relname LIKE 'track_%';

DROP FUNCTION public.pgct_expect_error(text);
DROP TABLE public.read_matrix;
DROP TABLE public.read_sync;
DROP TABLE public.read_replica;
DROP TABLE public.read_composite;
DROP TABLE public.read_rls;
DROP ROLE pgct_reader;
DROP EXTENSION pg_change_tracking;
SELECT count(*) AS remaining_schemas
FROM pg_namespace
WHERE nspname IN ('change_tracking', '_change_tracking');
