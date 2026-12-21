CREATE EXTENSION pg_change_tracking;
SET search_path = pg_catalog;
SET client_min_messages = warning;

CREATE FUNCTION public.pgct_expect_error(query text) RETURNS text
LANGUAGE plpgsql AS $$
BEGIN
    EXECUTE query;
    RETURN 'no error';
EXCEPTION WHEN OTHERS THEN
    RETURN SQLSTATE;
END
$$;

CREATE SCHEMA protect_schema;
CREATE TABLE public.protect_t (id integer PRIMARY KEY, v text);
CREATE TABLE public.protect_untracked (id integer PRIMARY KEY);
INSERT INTO public.protect_t VALUES (1, 'base');
SELECT change_tracking.enable('public.protect_t');
INSERT INTO public.protect_t VALUES (2, 'two');
SELECT change_tracking.current_version() AS initial_version;

SELECT public.pgct_expect_error(
    'TRUNCATE public.protect_t') AS truncate_tracked;
SELECT public.pgct_expect_error(
    'TRUNCATE public.protect_t, public.protect_untracked') AS truncate_multi;
SELECT count(*) AS rows_after_truncate_failures FROM public.protect_t;
SELECT public.pgct_expect_error(
    'ALTER TABLE public.protect_t ALTER COLUMN id TYPE bigint')
    AS alter_pk_type;
SELECT public.pgct_expect_error(
    'ALTER TABLE public.protect_t RENAME COLUMN id TO id2')
    AS rename_pk_column;
SELECT public.pgct_expect_error(
    'ALTER TABLE public.protect_t DROP COLUMN id') AS drop_pk_column;
SELECT public.pgct_expect_error(
    'ALTER TABLE public.protect_t DROP CONSTRAINT protect_t_pkey')
    AS drop_primary_key;
SELECT public.pgct_expect_error(
    'ALTER TABLE public.protect_t RENAME TO protect_t_renamed')
    AS rename_table;
SELECT public.pgct_expect_error(
    'ALTER TABLE public.protect_t SET SCHEMA protect_schema')
    AS move_table_schema;
SELECT public.pgct_expect_error(
    'DROP TABLE public.protect_t') AS drop_table;
SELECT public.pgct_expect_error(
    'ALTER TABLE public.protect_t DISABLE TRIGGER _pgct_capture')
    AS disable_capture_trigger;
SELECT public.pgct_expect_error(
    'DROP TRIGGER _pgct_capture ON public.protect_t')
    AS drop_capture_trigger;
SELECT public.pgct_expect_error(
    'ALTER TABLE public.protect_t DISABLE TRIGGER _pgct_no_truncate')
    AS disable_truncate_trigger;
SELECT public.pgct_expect_error(
    'ALTER TABLE public.protect_t ENABLE ROW LEVEL SECURITY')
    AS enable_rls;
SELECT public.pgct_expect_error(
    'ALTER TABLE public.protect_t SET UNLOGGED') AS set_unlogged;

SELECT count(*) AS tracked_after_errors FROM change_tracking.tracked_relations;
SELECT count(*) AS capture_triggers
FROM pg_trigger
WHERE tgrelid = 'public.protect_t'::regclass
  AND tgname = '_pgct_capture' AND NOT tgisinternal;
SELECT count(*) AS truncate_triggers
FROM pg_trigger
WHERE tgrelid = 'public.protect_t'::regclass
  AND tgname = '_pgct_no_truncate' AND NOT tgisinternal;
SELECT change_tracking.current_version() AS version_after_errors;

ALTER TABLE public.protect_t ADD COLUMN extra integer;
ALTER TABLE public.protect_t ALTER COLUMN v TYPE varchar(20);
ALTER TABLE public.protect_t RENAME COLUMN v TO v2;
CREATE INDEX protect_t_v2_idx ON public.protect_t (v2);
DROP INDEX public.protect_t_v2_idx;
UPDATE public.protect_t SET v2 = 'updated' WHERE id = 2;
INSERT INTO public.protect_t (id, v2, extra) VALUES (3, 'three', 9);
SELECT change_tracking.current_version() AS version_after_allowed_ddl;
SELECT id, change_version, change_operation
FROM change_tracking.changes_1(2)
ORDER BY id;

CREATE TABLE protect_schema.pt (id integer PRIMARY KEY);
SELECT change_tracking.enable('protect_schema.pt');
SELECT public.pgct_expect_error(
    'DROP SCHEMA protect_schema CASCADE') AS drop_schema;
SELECT count(*) AS protected_schema_tables
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'protect_schema' AND c.relname = 'pt';
SELECT count(*) AS protect_schema_tracked
FROM change_tracking.tracked_relations
WHERE relation = 'protect_schema.pt'::regclass;

SELECT change_tracking.current_version() AS old_checkpoint;
SELECT change_tracking.disable('public.protect_t');
SELECT change_tracking.enable('public.protect_t');
SELECT change_tracking.current_version() AS reactivation_version;
SELECT change_tracking.min_valid_version('public.protect_t')
       AS reactivation_min_valid;
SELECT public.pgct_expect_error(
    'SELECT * FROM change_tracking.changes_3(5)')
    AS expired_after_reenable;

SELECT change_tracking.disable('public.protect_t');
DROP TABLE public.protect_t;
CREATE TABLE public.protect_t (id bigint PRIMARY KEY, v text);
SELECT change_tracking.enable('public.protect_t');
SELECT change_tracking.current_version() AS recreate_version;
SELECT public.pgct_expect_error(
    'SELECT * FROM change_tracking.changes_4(5)')
    AS expired_after_recreate;

CREATE SCHEMA "unsafe;schema";
CREATE TABLE "unsafe;schema"."Odd ""Table""; --" (
    "pk; --" integer,
    val text,
    PRIMARY KEY ("pk; --")
);
SELECT change_tracking.enable(
    '"unsafe;schema"."Odd ""Table""; --"');
INSERT INTO "unsafe;schema"."Odd ""Table""; --" VALUES (1, 'a');
UPDATE "unsafe;schema"."Odd ""Table""; --" SET val = 'b' WHERE "pk; --" = 1;
SELECT change_tracking.current_version() AS malicious_version;
SELECT "pk; --", change_version, change_operation
FROM change_tracking.changes_5(9)
ORDER BY "pk; --";
SELECT change_tracking.disable(
    '"unsafe;schema"."Odd ""Table""; --"');
DROP TABLE "unsafe;schema"."Odd ""Table""; --";
DROP SCHEMA "unsafe;schema";

SELECT change_tracking.disable('public.protect_t');
SELECT change_tracking.disable('protect_schema.pt');
DROP TABLE public.protect_t;
DROP TABLE public.protect_untracked;
DROP TABLE protect_schema.pt;
DROP SCHEMA protect_schema;

SELECT count(*) AS tracked FROM change_tracking.tracked_relations;
SELECT count(*) AS capture_triggers
FROM pg_trigger WHERE tgname = '_pgct_capture' AND NOT tgisinternal;
SELECT count(*) AS truncate_triggers
FROM pg_trigger WHERE tgname = '_pgct_no_truncate' AND NOT tgisinternal;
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

CREATE TABLE public.drop_ext_t (id integer PRIMARY KEY);
SELECT change_tracking.enable('public.drop_ext_t');
INSERT INTO public.drop_ext_t VALUES (1);
DROP EXTENSION pg_change_tracking;
SELECT count(*) AS remaining_schemas
FROM pg_namespace
WHERE nspname IN ('change_tracking', '_change_tracking');
SELECT count(*) AS drop_ext_triggers
FROM pg_trigger
WHERE tgrelid = 'public.drop_ext_t'::regclass AND NOT tgisinternal;
SELECT count(*) AS drop_ext_rows FROM public.drop_ext_t;
DROP TABLE public.drop_ext_t;
DROP FUNCTION public.pgct_expect_error(text);
