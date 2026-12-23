\set ON_ERROR_STOP on

CREATE EXTENSION pg_change_tracking;

CREATE TABLE public.memory_t (
    code text COLLATE "C",
    seq integer,
    payload text,
    PRIMARY KEY (code, seq)
);
CREATE TABLE public.memory_no_pk (id integer);
CREATE TABLE public.memory_log (
    round_no integer NOT NULL,
    backend_pid integer NOT NULL,
    context_name text NOT NULL,
    used_bytes bigint NOT NULL,
    total_bytes bigint NOT NULL
);

SELECT change_tracking.enable('public.memory_t');
SELECT change_tracking.configure(change_retention => interval '1 hour');
SELECT change_tracking.current_version() AS memory_initial_version;

CREATE PROCEDURE public.pgct_memory_round(round_no integer)
LANGUAGE plpgsql AS $$
DECLARE
    prefix text := 'round-' || round_no || '-' || repeat('k', 80);
    min_version bigint;
    base_version bigint;
BEGIN
    BEGIN
        PERFORM change_tracking.enable('public.memory_no_pk');
    EXCEPTION WHEN feature_not_supported THEN
        NULL;
    END;

    BEGIN
        PERFORM change_tracking.enable('public.memory_t');
    EXCEPTION WHEN duplicate_object THEN
        NULL;
    END;

    BEGIN
        PERFORM * FROM change_tracking.changes_1(0);
    EXCEPTION WHEN invalid_parameter_value THEN
        NULL;
    END;

    SELECT last_version INTO base_version
    FROM _change_tracking.state
    FOR UPDATE;
    UPDATE _change_tracking.state
    SET last_version = last_version + 100
    WHERE singleton;

    INSERT INTO _change_tracking.versions (version)
    SELECT base_version + g FROM generate_series(1, 100) AS g;

    INSERT INTO _change_tracking.track_1
        (code, seq, change_version, change_operation, _pgct_order)
    SELECT prefix || '-' || g, g, base_version + g,
           CASE WHEN g = 1 THEN 'I' ELSE 'U' END, g
    FROM generate_series(1, 100) AS g;

    SELECT change_tracking.min_valid_version('public.memory_t')
    INTO min_version;
    PERFORM count(*) FROM change_tracking.changes_1(min_version);

    UPDATE _change_tracking.versions
    SET committed_at = now() - interval '2 hours'
    WHERE created_xid IS DISTINCT FROM
          pg_catalog.pg_current_xact_id_if_assigned();
    PERFORM change_tracking.cleanup(1000);

    INSERT INTO public.memory_log
    SELECT round_no, pg_backend_pid(), name, used_bytes, total_bytes
    FROM pg_backend_memory_contexts;
END
$$;

SELECT format('CALL public.pgct_memory_round(%s)', r)
FROM generate_series(1, 12) AS r
\gexec

SELECT round_no,
       min(backend_pid) AS backend_pid,
       sum(used_bytes) AS used_bytes,
       sum(total_bytes) AS total_bytes
FROM public.memory_log
GROUP BY round_no
ORDER BY round_no;

DO $$
DECLARE
    warm_used bigint;
    final_used bigint;
    growth bigint;
    distinct_backends integer;
BEGIN
    SELECT count(DISTINCT backend_pid) INTO distinct_backends
    FROM public.memory_log;
    IF distinct_backends <> 1 THEN
        RAISE EXCEPTION 'memory test did not use a single backend';
    END IF;

    SELECT sum(used_bytes) INTO warm_used
    FROM public.memory_log WHERE round_no = 5;
    SELECT sum(used_bytes) INTO final_used
    FROM public.memory_log WHERE round_no = 12;
    growth := final_used - warm_used;
    RAISE NOTICE 'backend memory growth round 5 to 12: % bytes', growth;
    IF growth > 4 * 1024 * 1024 THEN
        RAISE EXCEPTION 'persistent backend memory growth detected: % bytes',
            growth;
    END IF;
END
$$;

WITH warm AS (
    SELECT context_name, used_bytes
    FROM public.memory_log WHERE round_no = 5
), final AS (
    SELECT context_name, used_bytes
    FROM public.memory_log WHERE round_no = 12
)
SELECT COALESCE(final.context_name, warm.context_name) AS context_name,
       COALESCE(warm.used_bytes, 0) AS warm_used,
       COALESCE(final.used_bytes, 0) AS final_used,
       COALESCE(final.used_bytes, 0) - COALESCE(warm.used_bytes, 0) AS growth
FROM warm
FULL JOIN final USING (context_name)
WHERE COALESCE(final.used_bytes, 0) - COALESCE(warm.used_bytes, 0) <> 0
ORDER BY growth DESC
LIMIT 20;
