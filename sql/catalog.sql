CREATE EXTENSION pg_change_tracking;
SET search_path = pg_catalog;

SELECT relation::text, tracking_id, change_function
FROM change_tracking.tracked_relations
ORDER BY relation::text;

SELECT to_regprocedure('change_tracking.enable(regclass)') IS NOT NULL
       AS enable_present,
       to_regclass('_change_tracking.relation_columns') IS NOT NULL
       AS relation_columns,
       to_regclass('_change_tracking.consumer_state') IS NOT NULL
       AS consumer_state;

CREATE FUNCTION public.pgct_expect_error(query text) RETURNS text
LANGUAGE plpgsql AS $$
BEGIN
    EXECUTE query;
    RETURN 'no error';
EXCEPTION WHEN OTHERS THEN
    RETURN SQLSTATE;
END
$$;

CREATE ROLE pgct_unprivileged;
CREATE ROLE pgct_owner;

CREATE SCHEMA sales;
CREATE SCHEMA "odd schema";

CREATE TABLE public.uuid_table (id uuid PRIMARY KEY);
CREATE TABLE public.text_table (code text COLLATE "C" PRIMARY KEY);
CREATE TABLE public.numeric_table (id numeric(10,2) PRIMARY KEY);
CREATE TABLE public.date_table (id date PRIMARY KEY);
CREATE TABLE public.composite_table (
    currency varchar(3) COLLATE "C",
    reference_date date,
    seq bigint,
    amount numeric(8,2),
    PRIMARY KEY (reference_date, currency) INCLUDE (amount)
);
CREATE TABLE public.products (id integer PRIMARY KEY);
CREATE TABLE sales.products (id integer PRIMARY KEY);
CREATE TABLE "odd schema"."Odd ""Products""" (
    "Key One" integer,
    "Key ""Two""" text COLLATE "C",
    payload text,
    PRIMARY KEY ("Key One", "Key ""Two""")
);
CREATE TABLE public.no_pk (id integer);
CREATE TABLE public.reserved_version (change_version integer PRIMARY KEY);
CREATE TABLE public.reserved_operation (change_operation text PRIMARY KEY);
CREATE TABLE public.rls_table (id integer PRIMARY KEY);
ALTER TABLE public.rls_table ENABLE ROW LEVEL SECURITY;
CREATE TABLE public.owner_table (id integer PRIMARY KEY);
ALTER TABLE public.owner_table OWNER TO pgct_owner;

SELECT public.pgct_expect_error(
    'SELECT change_tracking.enable(''public.no_pk'')') AS no_pk;
SELECT public.pgct_expect_error(
    'SELECT change_tracking.enable(''public.reserved_version'')')
    AS reserved_version;
SELECT public.pgct_expect_error(
    'SELECT change_tracking.enable(''public.reserved_operation'')')
    AS reserved_operation;
SELECT public.pgct_expect_error(
    'SELECT change_tracking.enable(''public.rls_table'')') AS rls;
SELECT public.pgct_expect_error(
    'SELECT change_tracking.enable(''public.missing'')') AS missing;
SELECT public.pgct_expect_error(
    'SELECT change_tracking.enable(NULL)') AS null_relation;

SET ROLE pgct_unprivileged;
SELECT public.pgct_expect_error(
    'SELECT change_tracking.enable(''public.uuid_table'')') AS unauthorized;
SELECT public.pgct_expect_error(
    'SELECT count(*) FROM _change_tracking.relations') AS internal_access;
RESET ROLE;

SELECT last_version, last_tracking_id FROM _change_tracking.state;
SELECT count(*) AS tracked FROM change_tracking.tracked_relations;
SELECT count(*) AS aux_tables
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = '_change_tracking' AND c.relname LIKE 'track_%';

SELECT change_tracking.enable('public.uuid_table');
SELECT change_tracking.enable('public.text_table');
SELECT change_tracking.enable('public.numeric_table');
SELECT change_tracking.enable('public.date_table');
SELECT change_tracking.enable('public.composite_table');
SELECT change_tracking.enable('public.products');
SELECT change_tracking.enable('sales.products');
SELECT change_tracking.enable('"odd schema"."Odd ""Products"""');

SELECT count(*) AS source_triggers
FROM pg_trigger
WHERE tgrelid = 'public.uuid_table'::regclass AND NOT tgisinternal;

SELECT public.pgct_expect_error(
    'SELECT change_tracking.enable(''public.uuid_table'')') AS duplicate;
SELECT last_version, last_tracking_id FROM _change_tracking.state;
SELECT count(*) AS tracked FROM change_tracking.tracked_relations;

SELECT relation::text, tracking_id, change_function
FROM change_tracking.tracked_relations
ORDER BY relation::text;

SELECT r.relid::regclass::text AS relation,
       r.tracking_id,
       r.base_version,
       r.change_function,
       r.order_column,
       string_agg(pg_catalog.quote_ident(kc.column_name) || ' ' ||
                  pg_catalog.format_type(kc.type_oid, kc.type_mod) ||
                  CASE WHEN kc.collation_oid <> 0 THEN
                      ' COLLATE ' || co.collname
                  ELSE ''
                  END,
                  ', ' ORDER BY kc.position) AS key_columns
FROM _change_tracking.relations r
JOIN _change_tracking.key_columns kc ON kc.tracking_id = r.tracking_id
LEFT JOIN pg_collation co ON co.oid = kc.collation_oid
GROUP BY r.tracking_id, r.relid, r.base_version, r.change_function,
         r.order_column
ORDER BY relation;

SELECT r.relid::regclass::text AS relation,
       string_agg(a.attname, ', ' ORDER BY a.attnum) AS aux_columns
FROM _change_tracking.relations r
JOIN pg_class c ON c.relname = r.aux_table
               AND c.relnamespace = '_change_tracking'::regnamespace
JOIN pg_attribute a ON a.attrelid = c.oid
                   AND a.attnum > 0 AND NOT a.attisdropped
GROUP BY r.relid
ORDER BY relation;

SELECT r.relid::regclass::text AS relation,
       bool_and(a.atttypid = src.atttypid
                AND a.atttypmod = src.atttypmod
                AND a.attcollation = src.attcollation
                AND a.attnotnull) AS aux_key_matches_source,
       bool_and(a.attnum = kc.position) AS aux_key_order_matches
FROM _change_tracking.relations r
JOIN _change_tracking.key_columns kc ON kc.tracking_id = r.tracking_id
JOIN pg_class c ON c.relname = r.aux_table
               AND c.relnamespace = '_change_tracking'::regnamespace
JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = kc.column_name
JOIN pg_attribute src ON src.attrelid = r.relid
                     AND src.attname = kc.column_name
GROUP BY r.relid
ORDER BY relation;

SELECT change_tracking.disable('public.composite_table');
SELECT last_version, last_tracking_id FROM _change_tracking.state;
SELECT count(*) AS tracked FROM change_tracking.tracked_relations;
SELECT count(*) AS relations FROM _change_tracking.relations;
SELECT count(*) AS key_columns FROM _change_tracking.key_columns;
SELECT count(*) AS aux_tables
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = '_change_tracking' AND c.relname LIKE 'track_%';
SELECT to_regclass('_change_tracking.track_5') IS NULL AS aux_removed;
SELECT public.pgct_expect_error(
    'SELECT change_tracking.disable(''public.composite_table'')')
    AS disable_untracked;

SET ROLE pgct_unprivileged;
SELECT public.pgct_expect_error(
    'SELECT change_tracking.disable(''public.uuid_table'')')
    AS unauthorized_disable;
RESET ROLE;

SET ROLE pgct_owner;
SELECT change_tracking.enable('public.owner_table');
SELECT relation::text, tracking_id, change_function
FROM change_tracking.tracked_relations
WHERE relation = 'public.owner_table'::regclass;
RESET ROLE;

SELECT to_regprocedure('change_tracking.changes_9(bigint)') IS NOT NULL
       AS typed_function_created,
       to_regtype('_change_tracking.changes_9_row') IS NOT NULL
       AS row_type_created;

SET ROLE pgct_owner;
SELECT change_tracking.disable('public.owner_table');
RESET ROLE;

SELECT to_regprocedure('change_tracking.changes_9(bigint)') IS NULL
       AS typed_function_removed,
       to_regtype('_change_tracking.changes_9_row') IS NULL
       AS row_type_removed;
SELECT last_version, last_tracking_id FROM _change_tracking.state;
SELECT count(*) AS tracked FROM change_tracking.tracked_relations;

CREATE TABLE _change_tracking.track_10 (x integer);
SELECT public.pgct_expect_error(
    'SELECT change_tracking.enable(''public.owner_table'')')
    AS create_table_failure;
SELECT last_version, last_tracking_id FROM _change_tracking.state;
SELECT count(*) AS tracked FROM change_tracking.tracked_relations;
SELECT count(*) AS relations FROM _change_tracking.relations;
SELECT count(*) AS key_columns FROM _change_tracking.key_columns;
DROP TABLE _change_tracking.track_10;

DO $$
DECLARE
    tracked regclass;
BEGIN
    FOR tracked IN SELECT relation FROM change_tracking.tracked_relations
    LOOP
        PERFORM change_tracking.disable(tracked);
    END LOOP;
END
$$;

SELECT count(*) AS tracked FROM change_tracking.tracked_relations;
SELECT count(*) AS relations FROM _change_tracking.relations;
SELECT count(*) AS key_columns FROM _change_tracking.key_columns;
SELECT count(*) AS relation_columns FROM _change_tracking.relation_columns;
SELECT count(*) AS aux_tables
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = '_change_tracking' AND c.relname LIKE 'track_%';
SELECT last_version, last_tracking_id FROM _change_tracking.state;

DROP EXTENSION pg_change_tracking;
SELECT count(*) AS remaining_schemas
FROM pg_namespace
WHERE nspname IN ('change_tracking', '_change_tracking');

DROP FUNCTION public.pgct_expect_error(text);
DROP TABLE public.uuid_table;
DROP TABLE public.text_table;
DROP TABLE public.numeric_table;
DROP TABLE public.date_table;
DROP TABLE public.composite_table;
DROP TABLE public.products;
DROP TABLE public.no_pk;
DROP TABLE public.reserved_version;
DROP TABLE public.reserved_operation;
DROP TABLE public.rls_table;
DROP TABLE public.owner_table;
DROP TABLE sales.products;
DROP SCHEMA sales;
DROP TABLE "odd schema"."Odd ""Products""";
DROP SCHEMA "odd schema";
DROP ROLE pgct_unprivileged;
DROP ROLE pgct_owner;
