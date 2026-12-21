CREATE EXTENSION pg_change_tracking;

SELECT extname, extversion
FROM pg_extension
WHERE extname = 'pg_change_tracking';

SELECT nspname
FROM pg_namespace
WHERE nspname IN ('change_tracking', '_change_tracking')
ORDER BY nspname;

CREATE ROLE pgct_install_test;
SELECT has_schema_privilege('pgct_install_test', 'change_tracking', 'USAGE') AS api_usage,
       has_schema_privilege('pgct_install_test', 'change_tracking', 'CREATE') AS api_create,
       has_schema_privilege('pgct_install_test', '_change_tracking', 'USAGE') AS internal_usage;
DROP ROLE pgct_install_test;

LOAD 'pg_change_tracking';

DROP EXTENSION pg_change_tracking;

SELECT count(*) AS remaining_schemas
FROM pg_namespace
WHERE nspname IN ('change_tracking', '_change_tracking');
