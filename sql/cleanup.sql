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

CREATE ROLE pgct_cleanup_user;
CREATE TABLE public.cleanup_t (id integer PRIMARY KEY, v text);
SELECT change_tracking.enable('public.cleanup_t');

SELECT public.pgct_expect_error(
    'SELECT change_tracking.configure(change_retention => INTERVAL ''0 seconds'')')
    AS zero_retention;
SELECT public.pgct_expect_error(
    'SELECT change_tracking.configure(change_retention => INTERVAL ''-1 hour'')')
    AS negative_retention;
SELECT public.pgct_expect_error(
    'SELECT change_tracking.cleanup(0)') AS zero_batch;
SELECT public.pgct_expect_error(
    'SELECT change_tracking.cleanup(NULL)') AS null_batch;

SET ROLE pgct_cleanup_user;
SELECT public.pgct_expect_error(
    'SELECT change_tracking.configure(change_retention => INTERVAL ''1 hour'')')
    AS unauthorized_configure;
SELECT public.pgct_expect_error(
    'SELECT change_tracking.cleanup()') AS unauthorized_cleanup;
RESET ROLE;

SELECT change_tracking.configure();
SELECT change_retention FROM _change_tracking.state;

BEGIN;
INSERT INTO public.cleanup_t VALUES (1, 'a4');
INSERT INTO _change_tracking.versions (version)
VALUES (2), (3), (4), (5);
UPDATE _change_tracking.state SET last_version = 5;
INSERT INTO _change_tracking.track_1
    (id, change_version, change_operation, _pgct_order)
VALUES (1, 2, 'I', 1), (1, 3, 'U', 1), (1, 4, 'U', 1), (1, 5, 'U', 1);
COMMIT;
SELECT change_tracking.current_version() AS initial_version;

BEGIN;
UPDATE _change_tracking.versions
SET committed_at = now() - interval '2 days'
WHERE version = 1;
UPDATE _change_tracking.versions
SET committed_at = now() - interval '2 days' + interval '1 microsecond'
WHERE version = 2;
SELECT change_tracking.cleanup(10) AS exact_boundary_cleaned;
SELECT change_tracking.cleanup(10) AS boundary_not_crossed;
SELECT change_tracking.current_version() AS version_after_boundary;
SELECT change_tracking.min_valid_version('public.cleanup_t')
       AS min_valid_after_boundary;
COMMIT;

SELECT change_tracking.configure(change_retention => interval '1 hour');
SELECT change_retention FROM _change_tracking.state;
UPDATE _change_tracking.versions
SET committed_at = now() - interval '2 hours'
WHERE version IN (2, 3, 4);

SELECT change_tracking.cleanup(2) AS first_batch;
SELECT change_tracking.current_version() AS version_after_batch1;
SELECT change_tracking.min_valid_version('public.cleanup_t')
       AS min_valid_after_batch1;
SELECT public.pgct_expect_error(
    'SELECT * FROM change_tracking.changes_1(2)') AS expired_checkpoint;
SELECT id, change_version, change_operation
FROM change_tracking.changes_1(3)
ORDER BY id;
SELECT count(*) AS remaining_versions_after_batch1
FROM _change_tracking.versions WHERE version >= 4;

SELECT change_tracking.cleanup(2) AS second_batch;
SELECT change_tracking.current_version() AS version_after_batch2;
SELECT change_tracking.min_valid_version('public.cleanup_t')
       AS min_valid_after_batch2;
SELECT public.pgct_expect_error(
    'SELECT * FROM change_tracking.changes_1(3)') AS expired_after_batch2;
SELECT id, change_version, change_operation
FROM change_tracking.changes_1(4)
ORDER BY id;
SELECT change_tracking.cleanup(10) AS no_more_eligible;

BEGIN;
INSERT INTO public.cleanup_t VALUES (3, 'long');
INSERT INTO _change_tracking.versions (version) VALUES (6);
UPDATE _change_tracking.state SET last_version = 6;
INSERT INTO _change_tracking.track_1
    (id, change_version, change_operation, _pgct_order)
VALUES (3, 6, 'I', 1);
SELECT count(*) AS pending_commit_time
FROM _change_tracking.versions
WHERE version = 6 AND committed_at IS NULL;
SET CONSTRAINTS ALL IMMEDIATE;
COMMIT;

SELECT change_tracking.cleanup(10) AS first_observation;
SELECT version, committed_at > now() - interval '1 hour' AS recent_after_observation
FROM _change_tracking.versions WHERE version = 6;
UPDATE _change_tracking.versions
SET committed_at = now() - interval '2 hours'
WHERE version = 5;
SELECT change_tracking.cleanup(10) AS cleanup_before_long_check;
SELECT change_tracking.cleanup(10) AS long_transaction_retained;
SELECT count(*) AS long_version_present
FROM _change_tracking.versions WHERE version = 6;
SELECT change_tracking.min_valid_version('public.cleanup_t')
       AS min_valid_after_long;
SELECT id, change_version, change_operation
FROM change_tracking.changes_1(5)
ORDER BY id;

BEGIN;
INSERT INTO public.cleanup_t VALUES (4, 'four');
INSERT INTO public.cleanup_t VALUES (5, 'five');
INSERT INTO _change_tracking.versions (version) VALUES (7), (8);
UPDATE _change_tracking.state SET last_version = 8;
INSERT INTO _change_tracking.track_1
    (id, change_version, change_operation, _pgct_order)
VALUES (4, 7, 'I', 1), (5, 8, 'I', 1);
COMMIT;
SELECT change_tracking.current_version() AS version_before_failure;
UPDATE _change_tracking.versions
SET committed_at = now() - interval '2 hours'
WHERE version IN (6, 7, 8);

CREATE FUNCTION public.pgct_fail_cleanup() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'simulated cleanup failure';
END
$$;
CREATE TRIGGER fail_cleanup
BEFORE DELETE ON _change_tracking.track_1
FOR EACH STATEMENT EXECUTE FUNCTION public.pgct_fail_cleanup();

SELECT public.pgct_expect_error(
    'SELECT change_tracking.cleanup(10)') AS cleanup_failure;
SELECT change_tracking.current_version() AS version_after_failure;
SELECT change_tracking.min_valid_version('public.cleanup_t')
       AS min_valid_after_failure;
SELECT count(*) AS versions_after_failure
FROM _change_tracking.versions WHERE version BETWEEN 6 AND 8;
SELECT count(*) AS aux_rows_after_failure
FROM _change_tracking.track_1 WHERE change_version BETWEEN 6 AND 8;
SELECT id, change_version, change_operation
FROM change_tracking.changes_1(5)
ORDER BY id;

DROP TRIGGER fail_cleanup ON _change_tracking.track_1;
DROP FUNCTION public.pgct_fail_cleanup();

SELECT change_tracking.cleanup(2) AS batch_after_failure;
SELECT change_tracking.min_valid_version('public.cleanup_t')
       AS min_valid_after_failure_batch;
SELECT public.pgct_expect_error(
    'SELECT * FROM change_tracking.changes_1(6)') AS expired_after_failure_batch;
SELECT id, change_version, change_operation
FROM change_tracking.changes_1(7)
ORDER BY id;

SELECT change_tracking.cleanup(2) AS final_batch;
SELECT change_tracking.current_version() AS version_after_final_batch;
SELECT change_tracking.min_valid_version('public.cleanup_t')
       AS min_valid_after_final_batch;
SELECT count(*) AS versions_remaining FROM _change_tracking.versions;
SELECT public.pgct_expect_error(
    'SELECT * FROM change_tracking.changes_1(7)') AS expired_after_final_batch;
SELECT count(*) AS changes_at_clean_floor
FROM change_tracking.changes_1(8);
SELECT count(*) AS source_rows_after_cleanup FROM public.cleanup_t;

BEGIN;
INSERT INTO public.cleanup_t VALUES (6, 'after-cleanup');
INSERT INTO _change_tracking.versions (version) VALUES (9);
UPDATE _change_tracking.state SET last_version = 9;
INSERT INTO _change_tracking.track_1
    (id, change_version, change_operation, _pgct_order)
VALUES (6, 9, 'I', 1);
COMMIT;
SELECT change_tracking.current_version() AS version_after_new_change;
SELECT id, change_version, change_operation
FROM change_tracking.changes_1(8)
ORDER BY id;

SELECT change_tracking.disable('public.cleanup_t');
DROP FUNCTION public.pgct_expect_error(text);
DROP TABLE public.cleanup_t;
DROP ROLE pgct_cleanup_user;
DROP EXTENSION pg_change_tracking;
SELECT count(*) AS remaining_schemas
FROM pg_namespace
WHERE nspname IN ('change_tracking', '_change_tracking');
