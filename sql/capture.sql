CREATE EXTENSION pg_change_tracking;
SET search_path = pg_catalog;

CREATE TABLE public.cap_a (id integer PRIMARY KEY, v text);
CREATE TABLE public.cap_b (
    k text COLLATE "C",
    n integer,
    v text,
    PRIMARY KEY (k, n)
);
CREATE TABLE public.cap_pk (id integer PRIMARY KEY, v text);

SELECT change_tracking.enable('public.cap_a');
SELECT change_tracking.enable('public.cap_b');
SELECT change_tracking.enable('public.cap_pk');

SELECT change_tracking.current_version() AS initial_version;
SELECT change_tracking.min_valid_version('public.cap_a') AS cap_a_min,
       change_tracking.min_valid_version('public.cap_b') AS cap_b_min,
       change_tracking.min_valid_version('public.cap_pk') AS cap_pk_min;
SELECT count(*) AS capture_triggers
FROM pg_trigger
WHERE tgname = '_pgct_capture' AND NOT tgisinternal;

BEGIN;
INSERT INTO public.cap_a VALUES (1, 'a');
INSERT INTO public.cap_b VALUES ('x', 1, 'b');
SELECT change_tracking.current_version() AS writer_version;
COMMIT;

SELECT change_tracking.current_version() AS after_two_tables;
SELECT id, change_version, change_operation
FROM change_tracking.changes_1(3)
ORDER BY id;
SELECT k, n, change_version, change_operation
FROM change_tracking.changes_2(3)
ORDER BY k, n;

BEGIN;
INSERT INTO public.cap_a VALUES (100, 'rollback');
UPDATE public.cap_a SET v = 'no' WHERE id = 1;
SELECT change_tracking.current_version() AS writer_before_rollback;
ROLLBACK;

SELECT change_tracking.current_version() AS after_rollback;
SELECT count(*) AS ghost_after_rollback
FROM change_tracking.changes_1(3)
WHERE id = 100;

INSERT INTO public.cap_a VALUES (2, 'reuse');
SELECT change_tracking.current_version() AS after_reuse;

BEGIN;
SAVEPOINT s_first;
INSERT INTO public.cap_a VALUES (10, 'ghost');
ROLLBACK TO SAVEPOINT s_first;
INSERT INTO public.cap_a VALUES (11, 'kept');
COMMIT;

SELECT change_tracking.current_version() AS after_first_savepoint;
SELECT id, change_version, change_operation
FROM change_tracking.changes_1(5)
ORDER BY id;

BEGIN;
SAVEPOINT s_only;
INSERT INTO public.cap_a VALUES (12, 'ghost_only');
ROLLBACK TO SAVEPOINT s_only;
COMMIT;

SELECT change_tracking.current_version() AS after_only_savepoint;
SELECT count(*) AS ghost_only_savepoint
FROM change_tracking.changes_1(5)
WHERE id = 12;

BEGIN;
SAVEPOINT s1;
INSERT INTO public.cap_a VALUES (20, 'outer');
SAVEPOINT s2;
INSERT INTO public.cap_a VALUES (21, 'inner');
ROLLBACK TO SAVEPOINT s2;
UPDATE public.cap_a SET v = 'outer2' WHERE id = 20;
COMMIT;

SELECT change_tracking.current_version() AS after_nested_savepoint;
SELECT id, change_version, change_operation
FROM change_tracking.changes_1(6)
ORDER BY id;

BEGIN;
SAVEPOINT p1;
SAVEPOINT p2;
INSERT INTO public.cap_a VALUES (30, 'aborted');
ROLLBACK TO SAVEPOINT p1;
INSERT INTO public.cap_a VALUES (31, 'survives');
COMMIT;

SELECT change_tracking.current_version() AS after_parent_savepoint;
SELECT id, change_version, change_operation
FROM change_tracking.changes_1(7)
ORDER BY id;

BEGIN;
INSERT INTO public.cap_a VALUES (40, 'before');
SAVEPOINT s_before;
INSERT INTO public.cap_a VALUES (41, 'saved');
ROLLBACK TO SAVEPOINT s_before;
UPDATE public.cap_a SET v = 'before2' WHERE id = 40;
COMMIT;

SELECT change_tracking.current_version() AS after_acquired_before_savepoint;
SELECT id, change_version, change_operation
FROM change_tracking.changes_1(8)
ORDER BY id;

SELECT count(*) AS captured_keys,
       min(change_version) AS first_change_version,
       max(change_version) AS last_change_version
FROM change_tracking.changes_1(3);
SELECT id
FROM change_tracking.changes_1(3)
WHERE id IN (10, 12, 21, 30, 41)
ORDER BY id;

INSERT INTO public.cap_pk VALUES (1, 'one');
SELECT change_tracking.current_version() AS pk_insert_version;
UPDATE public.cap_pk SET id = 2 WHERE id = 1;
SELECT change_tracking.current_version() AS pk_update_version;
SELECT id, change_version, change_operation
FROM change_tracking.changes_3(10)
ORDER BY id;
SELECT count(*) AS after_pk_update
FROM change_tracking.changes_3(11);

INSERT INTO public.cap_b VALUES ('br', 1, 'x');
SELECT change_tracking.current_version() AS composite_insert_version;
UPDATE public.cap_b SET k = 'us' WHERE k = 'br' AND n = 1;
SELECT change_tracking.current_version() AS composite_key_update_version;
SELECT k, n, change_version, change_operation
FROM change_tracking.changes_2(12)
ORDER BY k, n;
UPDATE public.cap_b SET v = 'y' WHERE k = 'us' AND n = 1;
SELECT change_tracking.current_version() AS composite_update_version;
SELECT k, n, change_version, change_operation
FROM change_tracking.changes_2(13)
ORDER BY k, n;

-- Releasing a child savepoint must transfer version ownership to its parent.
SELECT change_tracking.current_version() AS before_released_savepoint;
BEGIN;
SAVEPOINT parent_sp;
SAVEPOINT child_sp;
INSERT INTO public.cap_a VALUES (9001, 'rolled back');
RELEASE SAVEPOINT child_sp;
ROLLBACK TO SAVEPOINT parent_sp;
INSERT INTO public.cap_a VALUES (9002, 'survives');
COMMIT;
SELECT change_tracking.current_version() AS after_released_savepoint;
SELECT id, change_version, change_operation
FROM change_tracking.changes_1((SELECT change_tracking.current_version() - 1))
WHERE id IN (9001, 9002) ORDER BY id;

SELECT change_tracking.disable('public.cap_a');
SELECT change_tracking.disable('public.cap_b');
SELECT change_tracking.disable('public.cap_pk');

SELECT count(*) AS tracked FROM change_tracking.tracked_relations;
SELECT count(*) AS capture_triggers
FROM pg_trigger
WHERE tgname = '_pgct_capture' AND NOT tgisinternal;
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

DROP TABLE public.cap_a;
DROP TABLE public.cap_b;
DROP TABLE public.cap_pk;
DROP EXTENSION pg_change_tracking;
SELECT count(*) AS remaining_schemas
FROM pg_namespace
WHERE nspname IN ('change_tracking', '_change_tracking');
