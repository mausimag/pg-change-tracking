\echo Use "CREATE EXTENSION pg_change_tracking" to load this file. \quit

CREATE SCHEMA change_tracking;
CREATE SCHEMA _change_tracking;

GRANT USAGE ON SCHEMA change_tracking TO PUBLIC;
REVOKE ALL ON SCHEMA _change_tracking FROM PUBLIC;

CREATE TABLE _change_tracking.state (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    last_version bigint NOT NULL,
    last_tracking_id bigint NOT NULL,
    cleaned_through bigint NOT NULL,
    change_retention interval NOT NULL
);

INSERT INTO _change_tracking.state
    (singleton, last_version, last_tracking_id, cleaned_through,
     change_retention)
VALUES (true, 0, 0, 0, INTERVAL '2 days');

CREATE TABLE _change_tracking.versions (
    version bigint PRIMARY KEY,
    created_xid xid8 NOT NULL DEFAULT pg_current_xact_id(),
    committed_at timestamptz
);

CREATE TABLE _change_tracking.relations (
    tracking_id bigint PRIMARY KEY,
    relid oid NOT NULL UNIQUE,
    schema_name name NOT NULL,
    table_name name NOT NULL,
    base_version bigint NOT NULL,
    aux_table name NOT NULL UNIQUE,
    change_function name NOT NULL UNIQUE,
    order_column name NOT NULL
);

CREATE TABLE _change_tracking.key_columns (
    tracking_id bigint NOT NULL REFERENCES _change_tracking.relations
        ON DELETE CASCADE,
    position smallint NOT NULL,
    column_name name NOT NULL,
    attnum smallint NOT NULL,
    type_oid oid NOT NULL,
    type_mod integer NOT NULL,
    collation_oid oid NOT NULL,
    PRIMARY KEY (tracking_id, position)
);

CREATE TABLE _change_tracking.logical_relations (
    tracking_id bigint PRIMARY KEY REFERENCES _change_tracking.relations
        ON DELETE CASCADE
);

CREATE TABLE _change_tracking.logical_columns (
    tracking_id bigint NOT NULL REFERENCES _change_tracking.relations
        ON DELETE CASCADE,
    position smallint NOT NULL,
    attnum smallint NOT NULL,
    column_name name NOT NULL,
    type_oid oid NOT NULL,
    type_mod integer NOT NULL,
    collation_oid oid NOT NULL,
    is_key boolean NOT NULL,
    PRIMARY KEY (tracking_id, position)
);

CREATE TABLE _change_tracking.logical_state (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    generation uuid NOT NULL,
    system_identifier bigint NOT NULL,
    database_oid oid NOT NULL,
    database_name text NOT NULL,
    slot_name text NOT NULL,
    publication_name text NOT NULL,
    plugin name NOT NULL,
    consistent_point pg_lsn NOT NULL,
    initial_version bigint NOT NULL,
    last_applied_version bigint NOT NULL,
    last_applied_commit_lsn pg_lsn NOT NULL,
    last_applied_end_lsn pg_lsn NOT NULL,
    applied_transactions bigint NOT NULL DEFAULT 0,
    applied_events bigint NOT NULL DEFAULT 0,
    status text NOT NULL CHECK (status IN ('ready', 'invalid')),
    invalid_reason text,
    updated_at timestamptz NOT NULL DEFAULT pg_catalog.clock_timestamp(),
    CHECK (last_applied_end_lsn >= last_applied_commit_lsn)
);

REVOKE ALL ON ALL TABLES IN SCHEMA _change_tracking FROM PUBLIC;

CREATE VIEW change_tracking.tracked_relations AS
SELECT r.relid::regclass AS relation,
       r.tracking_id,
       r.change_function
FROM _change_tracking.relations r;

GRANT SELECT ON change_tracking.tracked_relations TO PUBLIC;

CREATE FUNCTION _change_tracking.capture()
RETURNS trigger
AS 'MODULE_PATHNAME', 'pgct_capture'
LANGUAGE C
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION _change_tracking.no_truncate()
RETURNS trigger
AS 'MODULE_PATHNAME', 'pgct_no_truncate'
LANGUAGE C
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION _change_tracking.validate_read(relation_oid oid,
                                                since_version bigint)
RETURNS void
AS 'MODULE_PATHNAME', 'pgct_validate_read'
LANGUAGE C
SET search_path = pg_catalog, pg_temp;

REVOKE ALL ON FUNCTION _change_tracking.validate_read(oid, bigint) FROM PUBLIC;

CREATE FUNCTION _change_tracking.protect_ddl()
RETURNS event_trigger
AS 'MODULE_PATHNAME', 'pgct_protect_ddl'
LANGUAGE C
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION _change_tracking.on_ddl_start()
RETURNS event_trigger
AS 'MODULE_PATHNAME', 'pgct_on_ddl_start'
LANGUAGE C
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION change_tracking.enable(relation regclass)
RETURNS void
AS 'MODULE_PATHNAME', 'pgct_enable'
LANGUAGE C
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION change_tracking.enable_logical(relation regclass)
RETURNS void
AS 'MODULE_PATHNAME', 'pgct_enable_logical'
LANGUAGE C
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION change_tracking.disable(relation regclass)
RETURNS void
AS 'MODULE_PATHNAME', 'pgct_disable'
LANGUAGE C
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION change_tracking.current_version()
RETURNS bigint
AS 'MODULE_PATHNAME', 'pgct_current_version'
LANGUAGE C
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION change_tracking.min_valid_version(relation regclass)
RETURNS bigint
AS 'MODULE_PATHNAME', 'pgct_min_valid_version'
LANGUAGE C
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION change_tracking.configure(
    change_retention interval DEFAULT NULL
)
RETURNS void
AS 'MODULE_PATHNAME', 'pgct_configure'
LANGUAGE C
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION change_tracking.cleanup(max_versions integer DEFAULT 1000)
RETURNS bigint
AS 'MODULE_PATHNAME', 'pgct_cleanup'
LANGUAGE C
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp;

CREATE EVENT TRIGGER pgct_protect_ddl
ON ddl_command_end
EXECUTE FUNCTION _change_tracking.protect_ddl();

CREATE EVENT TRIGGER pgct_on_ddl_start
ON ddl_command_start
EXECUTE FUNCTION _change_tracking.on_ddl_start();
