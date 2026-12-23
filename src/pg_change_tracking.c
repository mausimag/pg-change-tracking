#include "postgres.h"

#include "access/relation.h"
#include "catalog/pg_class.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "commands/event_trigger.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "nodes/parsenodes.h"
#include "storage/proc.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/fmgrprotos.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/ruleutils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"

#include <inttypes.h>

PG_MODULE_MAGIC;

PG_FUNCTION_INFO_V1(pgct_enable);
PG_FUNCTION_INFO_V1(pgct_disable);
PG_FUNCTION_INFO_V1(pgct_current_version);
PG_FUNCTION_INFO_V1(pgct_min_valid_version);
PG_FUNCTION_INFO_V1(pgct_validate_read);
PG_FUNCTION_INFO_V1(pgct_configure);
PG_FUNCTION_INFO_V1(pgct_cleanup);
PG_FUNCTION_INFO_V1(pgct_protect_ddl);
PG_FUNCTION_INFO_V1(pgct_protect_publication);

Datum pgct_enable(PG_FUNCTION_ARGS);
Datum pgct_disable(PG_FUNCTION_ARGS);
Datum pgct_current_version(PG_FUNCTION_ARGS);
Datum pgct_min_valid_version(PG_FUNCTION_ARGS);
Datum pgct_validate_read(PG_FUNCTION_ARGS);
Datum pgct_configure(PG_FUNCTION_ARGS);
Datum pgct_cleanup(PG_FUNCTION_ARGS);
Datum pgct_protect_ddl(PG_FUNCTION_ARGS);
Datum pgct_protect_publication(PG_FUNCTION_ARGS);

typedef struct PgctKeyColumn
{
    AttrNumber attnum;
    char *name;
    Oid type_oid;
    int32 type_mod;
    Oid collation_oid;
    char *type_name;
    char *collation_name;
} PgctKeyColumn;

#define PGCT_CLEANUP_DEFAULT_BATCH 1000
#define PGCT_BOOTSTRAP_LOCK_KEY INT64_C(8099551806316769135)

static int pgct_internal_ddl_depth = 0;

static void pgct_check_owner(Relation rel);
static void pgct_require_superuser(const char *function_name);
static void pgct_check_ddl_invariants(void);
static void pgct_check_publication_invariants(void);
static bool pgct_try_lock_registration(bool shared);
static bool pgct_get_consumer_publication_latest(char **publication);
static void pgct_reject_registered_state(void);
static void pgct_require_ready_state_spi(void);
static bool pgct_pub_node_matches(Node *node, const char *pubname);
static int64 pgct_cleanup_batch(int32 max_versions);
static bool pgct_name_is_reserved(const char *name);
static bool pgct_key_name_exists(PgctKeyColumn *cols, int ncols,
                                 const char *name);
static char *pgct_choose_aux_column(PgctKeyColumn *cols, int ncols,
                                    const char *base);
static void pgct_insert_version_row(int64 version);
static int64 pgct_get_current_version_spi(void);
static void pgct_assert_readable(Oid relid, const char *relname);
static void pgct_find_tracking_relation(Oid relid, char **relname,
                                        int64 *base_version,
                                        int64 *cleaned_through);
static Oid pgct_find_regprocedure_oid(const char *signature);
static Oid pgct_find_regtype_oid(const char *name);
static bool pgct_is_extension_member(Oid classid, Oid objid);
static void pgct_drop_tracking_objects(const char *function_name);
static void pgct_enable_internal(Oid relid);
static void pgct_create_typed_objects(Oid relid, PgctKeyColumn *cols, int ncols,
                                      const char *aux_table,
                                      const char *order_column,
                                      const char *change_function);
static void pgct_append_key_list(StringInfo buf, PgctKeyColumn *cols, int ncols,
                                 const char *alias);

/*
 * Check ownership against the caller of the security-definer function, not
 * against the function owner.
 */
static void pgct_check_owner(Relation rel)
{
    Oid caller = GetOuterUserId();

    if (superuser_arg(caller) ||
        object_ownercheck(RelationRelationId, RelationGetRelid(rel), caller))
        return;

    ereport(ERROR,
            (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
             errmsg("permission denied for relation \"%s\"",
                    RelationGetRelationName(rel)),
             errdetail("Only the relation owner or a superuser can enable or "
                       "disable change tracking.")));
}

static void pgct_require_superuser(const char *function_name)
{
    Oid caller = GetOuterUserId();

    if (superuser_arg(caller))
        return;

    ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    errmsg("permission denied for function %s", function_name),
                    errdetail("Only a superuser can run %s.", function_name)));
}

static bool pgct_name_is_reserved(const char *name)
{
    return strcmp(name, "change_version") == 0 ||
           strcmp(name, "change_operation") == 0;
}

static bool pgct_key_name_exists(PgctKeyColumn *cols, int ncols,
                                 const char *name)
{
    int i;

    for (i = 0; i < ncols; i++)
    {
        if (strcmp(cols[i].name, name) == 0)
            return true;
    }
    return false;
}

static char *pgct_choose_aux_column(PgctKeyColumn *cols, int ncols,
                                    const char *base)
{
    char *candidate = pstrdup(base);
    int suffix = 0;

    while (pgct_key_name_exists(cols, ncols, candidate))
    {
        pfree(candidate);
        suffix++;
        candidate = psprintf("%s_%d", base, suffix);
    }
    return candidate;
}

static void pgct_insert_version_row(int64 version)
{
    Oid argtypes[1] = {INT8OID};
    Datum values[1];
    int rc;

    values[0] = Int64GetDatum(version);
    rc = SPI_execute_with_args(
        "INSERT INTO _change_tracking.versions (version) VALUES ($1)", 1,
        argtypes, values, NULL, false, 0);
    if (rc != SPI_OK_INSERT)
        elog(ERROR, "could not record change tracking version");
}

static int64 pgct_get_current_version_spi(void)
{
    int rc;
    bool isnull;
    Datum value;

    rc = SPI_execute(
        "SELECT GREATEST("
        "(SELECT cleaned_through FROM _change_tracking.state), "
        "COALESCE((SELECT max(version) FROM _change_tracking.versions "
        "WHERE created_xid IS DISTINCT FROM "
        "pg_catalog.pg_current_xact_id_if_assigned()), 0))",
        true, 1);
    if (rc != SPI_OK_SELECT || SPI_processed != 1)
        elog(ERROR, "could not read current change tracking version");

    value =
        SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
    if (isnull)
        elog(ERROR, "current change tracking version is null");
    return DatumGetInt64(value);
}

static void pgct_assert_readable(Oid relid, const char *relname)
{
    Oid caller = GetOuterUserId();

    if (superuser_arg(caller) ||
        object_ownercheck(RelationRelationId, relid, caller) ||
        pg_class_aclcheck(relid, caller, ACL_SELECT) == ACLCHECK_OK)
        return;

    ereport(ERROR,
            (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
             errmsg("permission denied for relation \"%s\"", relname),
             errdetail("SELECT privilege on the source relation is required "
                       "to read change tracking data.")));
}

static void pgct_find_tracking_relation(Oid relid, char **relname,
                                        int64 *base_version,
                                        int64 *cleaned_through)
{
    Oid argtypes[1] = {OIDOID};
    Datum values[1];
    int rc;
    bool isnull;
    Datum value;
    char *name;

    values[0] = ObjectIdGetDatum(relid);
    rc = SPI_execute_with_args("SELECT r.base_version, s.cleaned_through "
                               "FROM _change_tracking.relations r "
                               "CROSS JOIN _change_tracking.state s "
                               "WHERE r.relid = $1",
                               1, argtypes, values, NULL, true, 0);
    if (rc != SPI_OK_SELECT)
        elog(ERROR, "could not inspect tracked relation");

    name = get_rel_name(relid);
    if (name == NULL)
        name = psprintf("%u", relid);
    if (relname != NULL)
        *relname = name;

    if (SPI_processed == 0)
        ereport(ERROR, (errcode(ERRCODE_UNDEFINED_OBJECT),
                        errmsg("relation \"%s\" is not tracked", name),
                        errhint("Enable change tracking before reading it.")));

    value =
        SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
    if (isnull)
        elog(ERROR, "tracking base version is null");
    *base_version = DatumGetInt64(value);

    value =
        SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull);
    if (isnull)
        elog(ERROR, "cleaned version is null");
    *cleaned_through = DatumGetInt64(value);
}

static Oid pgct_find_regprocedure_oid(const char *signature)
{
    Oid argtypes[1] = {TEXTOID};
    Datum values[1];
    bool isnull;
    int rc;
    Datum value;

    values[0] = CStringGetTextDatum(signature);
    rc = SPI_execute_with_args("SELECT pg_catalog.to_regprocedure($1)", 1,
                               argtypes, values, NULL, true, 0);
    if (rc != SPI_OK_SELECT)
        elog(ERROR, "could not look up tracking function");
    if (SPI_processed == 0)
        return InvalidOid;

    value =
        SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
    if (isnull)
        return InvalidOid;
    return DatumGetObjectId(value);
}

static Oid pgct_find_regtype_oid(const char *name)
{
    Oid argtypes[1] = {TEXTOID};
    Datum values[1];
    bool isnull;
    int rc;
    Datum value;

    values[0] = CStringGetTextDatum(name);
    rc = SPI_execute_with_args("SELECT pg_catalog.to_regtype($1)", 1, argtypes,
                               values, NULL, true, 0);
    if (rc != SPI_OK_SELECT)
        elog(ERROR, "could not look up tracking row type");
    if (SPI_processed == 0)
        return InvalidOid;

    value =
        SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
    if (isnull)
        return InvalidOid;
    return DatumGetObjectId(value);
}

static bool pgct_is_extension_member(Oid classid, Oid objid)
{
    Oid argtypes[2] = {OIDOID, OIDOID};
    Datum values[2];
    int rc;
    bool isnull;
    Datum value;

    values[0] = ObjectIdGetDatum(classid);
    values[1] = ObjectIdGetDatum(objid);
    rc = SPI_execute_with_args(
        "SELECT EXISTS ("
        "SELECT 1 FROM pg_catalog.pg_depend d "
        "JOIN pg_catalog.pg_extension e ON e.oid = d.refobjid "
        "WHERE e.extname = 'pg_change_tracking' "
        "AND d.classid = $1 AND d.objid = $2 AND d.deptype = 'e')",
        2, argtypes, values, NULL, true, 0);
    if (rc != SPI_OK_SELECT || SPI_processed != 1)
        elog(ERROR, "could not inspect extension membership");

    value =
        SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
    if (isnull)
        elog(ERROR, "extension membership result is null");
    return DatumGetBool(value);
}

static void pgct_drop_tracking_objects(const char *function_name)
{
    char *signature;
    char *type_name;
    char *qualified_type;
    Oid proc_oid;
    Oid type_oid;
    int rc;

    signature =
        psprintf("change_tracking.%s(bigint)", quote_identifier(function_name));
    proc_oid = pgct_find_regprocedure_oid(signature);
    if (OidIsValid(proc_oid))
    {
        if (pgct_is_extension_member(ProcedureRelationId, proc_oid))
        {
            char *sql;

            sql =
                psprintf("ALTER EXTENSION pg_change_tracking DROP FUNCTION %s",
                         signature);
            rc = SPI_execute(sql, false, 0);
            if (rc != SPI_OK_UTILITY)
                elog(ERROR,
                     "could not remove tracking function from extension");
        }

        {
            char *sql;

            sql = psprintf("DROP FUNCTION %s", signature);
            rc = SPI_execute(sql, false, 0);
            if (rc != SPI_OK_UTILITY)
                elog(ERROR, "could not drop tracking function");
        }
    }

    type_name = psprintf("%s_row", function_name);
    qualified_type =
        psprintf("_change_tracking.%s", quote_identifier(type_name));
    type_oid = pgct_find_regtype_oid(qualified_type);
    if (OidIsValid(type_oid))
    {
        if (pgct_is_extension_member(TypeRelationId, type_oid))
        {
            char *sql;

            sql = psprintf("ALTER EXTENSION pg_change_tracking DROP TYPE %s",
                           qualified_type);
            rc = SPI_execute(sql, false, 0);
            if (rc != SPI_OK_UTILITY)
                elog(ERROR,
                     "could not remove tracking row type from extension");
        }

        {
            char *sql;

            sql = psprintf("DROP TYPE %s", qualified_type);
            rc = SPI_execute(sql, false, 0);
            if (rc != SPI_OK_UTILITY)
                elog(ERROR, "could not drop tracking row type");
        }
    }
}

static void pgct_append_key_list(StringInfo buf, PgctKeyColumn *cols, int ncols,
                                 const char *alias)
{
    int i;

    for (i = 0; i < ncols; i++)
    {
        if (i > 0)
            appendStringInfoString(buf, ", ");
        if (alias != NULL)
            appendStringInfo(buf, "%s.%s", alias,
                             quote_identifier(cols[i].name));
        else
            appendStringInfoString(buf, quote_identifier(cols[i].name));
    }
}

static void pgct_create_typed_objects(Oid relid, PgctKeyColumn *cols, int ncols,
                                      const char *aux_table,
                                      const char *order_column,
                                      const char *change_function)
{
    char *row_type = psprintf("%s_row", change_function);
    StringInfoData sql;
    StringInfoData body;
    char *max_alias;
    char *first_alias;
    char *last_alias;
    char *max_q;
    char *first_q;
    char *last_q;
    char *order_q;
    char *aux_q;
    char *body_literal;
    int i;
    int rc;

    initStringInfo(&sql);
    appendStringInfo(&sql, "CREATE TYPE _change_tracking.%s AS (",
                     quote_identifier(row_type));
    for (i = 0; i < ncols; i++)
    {
        appendStringInfo(&sql, "%s%s %s", i > 0 ? ", " : "",
                         quote_identifier(cols[i].name), cols[i].type_name);
        if (cols[i].collation_name != NULL)
            appendStringInfo(&sql, " COLLATE %s", cols[i].collation_name);
    }
    appendStringInfoString(&sql, ", change_version bigint, "
                                 "change_operation char(1))");
    rc = SPI_execute(sql.data, false, 0);
    if (rc != SPI_OK_UTILITY)
        elog(ERROR, "could not create tracking row type");

    resetStringInfo(&sql);
    appendStringInfo(&sql,
                     "ALTER EXTENSION pg_change_tracking ADD TYPE "
                     "_change_tracking.%s",
                     quote_identifier(row_type));
    rc = SPI_execute(sql.data, false, 0);
    if (rc != SPI_OK_UTILITY)
        elog(ERROR, "could not add tracking row type to extension");

    max_alias = pgct_choose_aux_column(cols, ncols, "_pgct_max_version");
    first_alias = pgct_choose_aux_column(cols, ncols, "_pgct_first_op");
    last_alias = pgct_choose_aux_column(cols, ncols, "_pgct_last_op");
    max_q = pstrdup(quote_identifier(max_alias));
    first_q = pstrdup(quote_identifier(first_alias));
    last_q = pstrdup(quote_identifier(last_alias));
    order_q = pstrdup(quote_identifier(order_column));
    aux_q = pstrdup(quote_identifier(aux_table));

    initStringInfo(&body);
    appendStringInfoString(&body, "#variable_conflict use_column\n");
    appendStringInfoString(&body, "BEGIN\n");
    appendStringInfo(
        &body, "    PERFORM _change_tracking.validate_read(%u::oid, $1);\n",
        relid);
    appendStringInfoString(&body, "    RETURN QUERY\n");
    appendStringInfoString(&body, "    WITH _pgct_grouped AS (\n");
    appendStringInfoString(&body, "        SELECT ");
    pgct_append_key_list(&body, cols, ncols, NULL);
    appendStringInfo(&body,
                     ", max(change_version) AS %s, "
                     "(array_agg(change_operation::text "
                     "ORDER BY change_version, %s))[1] AS %s, "
                     "(array_agg(change_operation::text "
                     "ORDER BY change_version, %s))"
                     "[array_length(array_agg(change_operation::text "
                     "ORDER BY change_version, %s), 1)] AS %s\n",
                     max_q, order_q, first_q, order_q, order_q, last_q);
    appendStringInfo(&body, "        FROM _change_tracking.%s\n", aux_q);
    appendStringInfoString(&body, "        WHERE change_version > $1\n");
    appendStringInfoString(&body, "        GROUP BY ");
    pgct_append_key_list(&body, cols, ncols, NULL);
    appendStringInfoString(&body, "\n    )\n    SELECT ");
    pgct_append_key_list(&body, cols, ncols, "s");
    appendStringInfo(&body, ",\n           s.%s AS change_version,\n", max_q);
    appendStringInfo(&body,
                     "           CASE WHEN s.%s = 'I' THEN 'I'::char(1) "
                     "WHEN s.%s = 'D' THEN 'D'::char(1) "
                     "ELSE 'U'::char(1) END AS change_operation\n",
                     first_q, last_q);
    appendStringInfoString(&body, "    FROM _pgct_grouped s\n");
    appendStringInfo(&body, "    WHERE NOT (s.%s = 'I' AND s.%s = 'D');\n",
                     first_q, last_q);
    appendStringInfoString(&body, "END");

    body_literal = quote_literal_cstr(body.data);

    resetStringInfo(&sql);
    appendStringInfo(&sql,
                     "CREATE FUNCTION change_tracking.%s(since_version bigint) "
                     "RETURNS SETOF _change_tracking.%s "
                     "LANGUAGE plpgsql SECURITY DEFINER "
                     "SET search_path = pg_catalog, pg_temp AS %s",
                     quote_identifier(change_function),
                     quote_identifier(row_type), body_literal);
    rc = SPI_execute(sql.data, false, 0);
    if (rc != SPI_OK_UTILITY)
        elog(ERROR, "could not create tracking function");

    resetStringInfo(&sql);
    appendStringInfo(&sql,
                     "ALTER EXTENSION pg_change_tracking ADD FUNCTION "
                     "change_tracking.%s(bigint)",
                     quote_identifier(change_function));
    rc = SPI_execute(sql.data, false, 0);
    if (rc != SPI_OK_UTILITY)
        elog(ERROR, "could not add tracking function to extension");
}

static bool pgct_try_lock_registration(bool shared)
{
    int rc;
    bool isnull;
    Datum value;
    const char *query;

    query = shared ? "SELECT pg_catalog.pg_try_advisory_xact_lock_shared("
                     "8099551806316769135)"
                   : "SELECT pg_catalog.pg_try_advisory_xact_lock("
                     "8099551806316769135)";
    rc = SPI_execute(query, false, 1);
    if (rc != SPI_OK_SELECT || SPI_processed != 1)
        elog(ERROR, "could not lock change tracking registration");

    value =
        SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
    if (isnull)
        elog(ERROR, "registration lock result is null");
    return DatumGetBool(value);
}

/*
 * Read persisted consumer metadata with a fresh snapshot so administrative
 * operations started with an older REPEATABLE READ/SERIALIZABLE snapshot can
 * still detect a concurrent bootstrap.
 */
static bool pgct_get_consumer_publication_latest(char **publication)
{
    SPIPlanPtr plan;
    Snapshot snapshot;
    int rc;
    char *value;

    *publication = NULL;
    plan = SPI_prepare("SELECT publication_name::text "
                       "FROM _change_tracking.consumer_state WHERE singleton",
                       0, NULL);
    if (plan == NULL)
        elog(ERROR, "could not prepare consumer state query");

    snapshot = GetLatestSnapshot();
    rc = SPI_execute_snapshot(plan, NULL, NULL, snapshot, InvalidSnapshot, true,
                              false, 1);
    SPI_freeplan(plan);
    if (rc != SPI_OK_SELECT)
        elog(ERROR, "could not inspect consumer state");

    if (SPI_processed == 0)
        return false;

    value = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
    if (value == NULL)
        elog(ERROR, "consumer state publication name is null");
    *publication = pstrdup(value);
    return true;
}

static void pgct_reject_registered_state(void)
{
    char *publication = NULL;

    if (pgct_get_consumer_publication_latest(&publication))
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("cannot change tracked relations after bootstrap"),
                 errdetail("The set of tracked relations is fixed while "
                           "synchronization state exists."),
                 errhint("Drop and recreate the extension to change tracked "
                         "relations, then bootstrap again.")));
}

static void pgct_require_ready_state_spi(void)
{
    int rc;
    char *status;

    rc = SPI_execute("SELECT status::text FROM _change_tracking.consumer_state "
                     "WHERE singleton",
                     true, 1);
    if (rc != SPI_OK_SELECT)
        elog(ERROR, "could not inspect consumer state");
    if (SPI_processed == 0)
        return;

    status = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
    if (status == NULL)
        elog(ERROR, "consumer state status is null");
    if (strcmp(status, "ready") != 0)
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("change tracking synchronization state is invalid"),
                 errdetail("Reading changes is unavailable after "
                           "synchronization was invalidated."),
                 errhint("Perform a fresh bootstrap and full reload of tracked "
                         "relations.")));
}

static void pgct_check_publication_invariants(void)
{
    int rc;
    bool isnull;
    Datum value;
    char *pubname;
    char *pubname_copy;
    Oid argtypes[1] = {TEXTOID};
    Datum values[1];

    rc = SPI_execute(
        "SELECT publication_name::text FROM _change_tracking.consumer_state "
        "WHERE singleton",
        true, 1);
    if (rc != SPI_OK_SELECT)
        elog(ERROR, "could not inspect consumer state");
    if (SPI_processed == 0)
        return;

    pubname = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
    if (pubname == NULL)
        elog(ERROR, "consumer state publication name is null");
    pubname_copy = pstrdup(pubname);
    values[0] = CStringGetTextDatum(pubname_copy);

    rc = SPI_execute_with_args(
        "SELECT puballtables, pubinsert, pubupdate, pubdelete, pubtruncate "
        "FROM pg_catalog.pg_publication WHERE pubname = $1",
        1, argtypes, values, NULL, false, 1);
    if (rc != SPI_OK_SELECT)
        elog(ERROR, "could not inspect publication");

    if (SPI_processed == 0)
        ereport(
            ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("cannot modify publication \"%s\" used by change tracking",
                    pubname_copy),
             errdetail("The bound publication is missing or was renamed."),
             errhint("Stop the consumer and follow the documented reset "
                     "procedure.")));

    if (DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
                                   1, &isnull)) ||
        isnull ||
        !DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0],
                                    SPI_tuptable->tupdesc, 2, &isnull)) ||
        isnull ||
        !DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0],
                                    SPI_tuptable->tupdesc, 3, &isnull)) ||
        isnull ||
        !DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0],
                                    SPI_tuptable->tupdesc, 4, &isnull)) ||
        isnull ||
        !DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0],
                                    SPI_tuptable->tupdesc, 5, &isnull)) ||
        isnull)
        ereport(
            ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("cannot modify publication \"%s\" used by change tracking",
                    pubname_copy),
             errdetail("The publication must be explicit and publish insert, "
                       "update, delete and truncate."),
             errhint("Stop the consumer and follow the documented reset "
                     "procedure.")));

    rc = SPI_execute_with_args(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_publication_tables "
        "WHERE pubname::text = $1 AND rowfilter IS NOT NULL)",
        1, argtypes, values, NULL, false, 1);
    if (rc != SPI_OK_SELECT || SPI_processed != 1)
        elog(ERROR, "could not inspect publication row filters");
    value =
        SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
    if (isnull || DatumGetBool(value))
        ereport(
            ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("cannot modify publication \"%s\" used by change tracking",
                    pubname_copy),
             errdetail("Publication row filters can omit tracked changes."),
             errhint("Stop the consumer and follow the documented reset "
                     "procedure.")));

    rc = SPI_execute_with_args(
        "SELECT "
        "(SELECT count(*) FROM pg_catalog.pg_publication_tables "
        "WHERE pubname::text = $1), "
        "(SELECT count(*) FROM _change_tracking.relations r "
        "JOIN pg_catalog.pg_publication_tables pt "
        "ON pt.pubname::text = $1 "
        "AND pt.schemaname::text = r.schema_name::text "
        "AND pt.tablename::text = r.table_name::text), "
        "(SELECT count(*) FROM _change_tracking.relations)",
        1, argtypes, values, NULL, false, 1);
    if (rc != SPI_OK_SELECT || SPI_processed != 1)
        elog(ERROR, "could not inspect publication membership");
    {
        int64 pub_tables = DatumGetInt64(SPI_getbinval(
            SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
        int64 matched = isnull
                            ? -1
                            : DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
                                                          SPI_tuptable->tupdesc,
                                                          2, &isnull));
        int64 registered = isnull ? -1
                                  : DatumGetInt64(SPI_getbinval(
                                        SPI_tuptable->vals[0],
                                        SPI_tuptable->tupdesc, 3, &isnull));

        if (isnull || pub_tables != matched || matched != registered)
            ereport(
                ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("cannot modify publication \"%s\" used by change "
                        "tracking",
                        pubname_copy),
                 errdetail("Publication membership does not match registered "
                           "relations."),
                 errhint("Stop the consumer and follow the documented reset "
                         "procedure.")));
    }

    rc = SPI_execute_with_args(
        "SELECT EXISTS ("
        "SELECT 1 FROM _change_tracking.relations r "
        "JOIN pg_catalog.pg_publication_tables pt "
        "ON pt.pubname::text = $1 "
        "AND pt.schemaname::text = r.schema_name::text "
        "AND pt.tablename::text = r.table_name::text "
        "WHERE (SELECT count(*) FROM pg_catalog.unnest(pt.attnames)) <> "
        "(SELECT count(*) FROM pg_catalog.pg_attribute a "
        "WHERE a.attrelid = r.relid AND a.attnum > 0 "
        "AND NOT a.attisdropped AND a.attgenerated = '') "
        "OR EXISTS ("
        "SELECT 1 FROM pg_catalog.unnest(pt.attnames) "
        "WITH ORDINALITY AS pub_col(attname, ord) "
        "JOIN (SELECT a.attname, "
        "row_number() OVER (ORDER BY a.attnum) AS ord "
        "FROM pg_catalog.pg_attribute a "
        "WHERE a.attrelid = r.relid AND a.attnum > 0 "
        "AND NOT a.attisdropped AND a.attgenerated = '') src "
        "ON src.ord = pub_col.ord "
        "WHERE pub_col.attname::text <> src.attname::text))",
        1, argtypes, values, NULL, false, 1);
    if (rc != SPI_OK_SELECT || SPI_processed != 1)
        elog(ERROR, "could not inspect publication columns");
    value =
        SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
    if (isnull || DatumGetBool(value))
        ereport(
            ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("cannot modify publication \"%s\" used by change tracking",
                    pubname_copy),
             errdetail("Publication columns can omit tracked columns."),
             errhint("Stop the consumer and follow the documented reset "
                     "procedure.")));
}

static void pgct_check_ddl_invariants(void)
{
    int rc;
    uint64 i;

    rc = SPI_execute(
        "SELECT pg_catalog.to_regclass('_change_tracking.relations') "
        "IS NOT NULL "
        "AND pg_catalog.to_regclass('_change_tracking.key_columns') "
        "IS NOT NULL "
        "AND pg_catalog.to_regclass('_change_tracking.state') IS NOT NULL "
        "AND pg_catalog.to_regclass('_change_tracking.versions') IS NOT NULL "
        "AND pg_catalog.to_regclass('_change_tracking.relation_columns') "
        "IS NOT NULL "
        "AND pg_catalog.to_regclass('_change_tracking.consumer_state') "
        "IS NOT NULL "
        "AND pg_catalog.to_regprocedure("
        "'_change_tracking.validate_read(oid,bigint)') IS NOT NULL "
        "AND pg_catalog.to_regprocedure("
        "'_change_tracking.protect_ddl()') IS NOT NULL "
        "AND pg_catalog.to_regprocedure("
        "'_change_tracking.protect_publication()') IS NOT NULL",
        false, 1);
    if (rc != SPI_OK_SELECT || SPI_processed != 1)
        elog(ERROR, "could not inspect internal change tracking objects");

    {
        bool isnull;
        Datum value;

        value = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1,
                              &isnull);
        if (isnull || !DatumGetBool(value))
            ereport(ERROR,
                    (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                     errmsg("cannot modify internal change tracking objects"),
                     errdetail("Internal change tracking tables or functions "
                               "are missing or altered."),
                     errhint("Use change_tracking.disable() or DROP EXTENSION "
                             "to remove tracking.")));
    }

    rc = SPI_execute(
        "SELECT r.schema_name::text || '.' || r.table_name::text AS relation, "
        "CASE "
        "WHEN c.oid IS NULL THEN 'relation no longer exists' "
        "WHEN n.nspname::text <> r.schema_name::text "
        "OR c.relname::text <> r.table_name::text "
        "THEN 'relation was renamed or moved' "
        "WHEN c.relkind <> 'r' THEN "
        "'relation is no longer an ordinary table' "
        "WHEN c.relpersistence <> 'p' THEN 'relation persistence changed' "
        "WHEN c.relrowsecurity OR c.relforcerowsecurity THEN "
        "'row-level security was enabled' "
        "WHEN (SELECT count(*) FROM _change_tracking.key_columns kc "
        "WHERE kc.tracking_id = r.tracking_id) <> "
        "(SELECT count(*) FROM _change_tracking.key_columns kc "
        "JOIN pg_catalog.pg_attribute a "
        "ON a.attrelid = r.relid AND a.attnum = kc.attnum "
        "WHERE kc.tracking_id = r.tracking_id AND NOT a.attisdropped "
        "AND a.attname = kc.column_name "
        "AND a.atttypid = kc.type_oid AND a.atttypmod = kc.type_mod "
        "AND a.attcollation = kc.collation_oid AND a.attnotnull) "
        "THEN 'primary key columns were altered' "
        "WHEN (SELECT count(*) FROM pg_catalog.pg_index idx "
        "WHERE idx.indrelid = r.relid AND idx.indisprimary "
        "AND idx.indisvalid) <> 1 "
        "THEN 'primary key definition changed' "
        "WHEN NOT EXISTS ("
        "SELECT 1 FROM pg_catalog.pg_index idx "
        "WHERE idx.indrelid = r.relid AND idx.indisprimary "
        "AND idx.indisvalid "
        "AND idx.indnkeyatts = (SELECT count(*) "
        "FROM _change_tracking.key_columns kc "
        "WHERE kc.tracking_id = r.tracking_id) "
        "AND (SELECT array_agg(kc.attnum::smallint ORDER BY kc.position) "
        "FROM _change_tracking.key_columns kc "
        "WHERE kc.tracking_id = r.tracking_id) = "
        "(SELECT array_agg(idx.indkey[g]::smallint ORDER BY g) "
        "FROM pg_catalog.generate_series(0, idx.indnkeyatts - 1) g)) "
        "THEN 'primary key definition changed' "
        "WHEN NOT EXISTS (SELECT 1 FROM pg_catalog.pg_class ac "
        "WHERE ac.relname = r.aux_table "
        "AND ac.relnamespace = '_change_tracking'::regnamespace) "
        "THEN 'internal auxiliary table is missing' "
        "WHEN NOT EXISTS ("
        "SELECT 1 FROM pg_catalog.pg_proc p "
        "JOIN pg_catalog.pg_namespace pn ON pn.oid = p.pronamespace "
        "WHERE pn.nspname = 'change_tracking' "
        "AND p.proname = r.change_function AND p.pronargs = 1) "
        "THEN 'typed change function is missing' "
        "WHEN NOT EXISTS ("
        "SELECT 1 FROM pg_catalog.pg_type t "
        "JOIN pg_catalog.pg_namespace tn ON tn.oid = t.typnamespace "
        "WHERE tn.nspname = '_change_tracking' "
        "AND t.typname = (r.change_function::text || '_row')::name) "
        "THEN 'typed row type is missing' "
        "ELSE NULL END AS reason "
        "FROM _change_tracking.relations r "
        "LEFT JOIN pg_catalog.pg_class c ON c.oid = r.relid "
        "LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
        "ORDER BY r.tracking_id",
        false, 0);
    if (rc != SPI_OK_SELECT)
        elog(ERROR, "could not verify tracked relation invariants");

    for (i = 0; i < SPI_processed; i++)
    {
        HeapTuple tuple = SPI_tuptable->vals[i];
        TupleDesc desc = SPI_tuptable->tupdesc;
        char *relation = SPI_getvalue(tuple, desc, 1);
        char *reason = SPI_getvalue(tuple, desc, 2);

        if (reason != NULL)
        {
            char *relation_copy = pstrdup(relation != NULL ? relation : "");
            char *reason_copy = pstrdup(reason);

            ereport(
                ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("cannot modify tracked relation \"%s\"", relation_copy),
                 errdetail("%s.", reason_copy),
                 errhint("Disable change tracking before performing this "
                         "DDL operation.")));
        }
    }

    pgct_check_publication_invariants();
}

static bool pgct_pub_node_matches(Node *node, const char *pubname)
{
    if (node == NULL || pubname == NULL)
        return false;
    if (IsA(node, String))
        return strcmp(strVal((String *)node), pubname) == 0;
    if (IsA(node, RangeVar))
    {
        RangeVar *rv = (RangeVar *)node;

        return rv->relname != NULL && strcmp(rv->relname, pubname) == 0;
    }
    if (IsA(node, List))
    {
        ListCell *lc;

        foreach (lc, (List *)node)
        {
            if (pgct_pub_node_matches((Node *)lfirst(lc), pubname))
                return true;
        }
    }
    return false;
}

Datum pgct_protect_publication(PG_FUNCTION_ARGS)
{
    EventTriggerData *ev;
    AlterPublicationStmt *alter_stmt = NULL;
    RenameStmt *rename_stmt = NULL;
    DropStmt *drop_stmt = NULL;
    bool publication_ddl = false;
    char *bound = NULL;

    if (!CALLED_AS_EVENT_TRIGGER(fcinfo))
        elog(ERROR,
             "pgct_protect_publication must be called as an event trigger");

    if (pgct_internal_ddl_depth > 0)
        PG_RETURN_NULL();

    ev = (EventTriggerData *)fcinfo->context;
    if (ev->parsetree == NULL)
        PG_RETURN_NULL();

    if (IsA(ev->parsetree, AlterPublicationStmt))
    {
        alter_stmt = (AlterPublicationStmt *)ev->parsetree;
        if (alter_stmt->pubname == NULL)
            PG_RETURN_NULL();
        publication_ddl = true;
    }
    else if (IsA(ev->parsetree, RenameStmt))
    {
        rename_stmt = (RenameStmt *)ev->parsetree;
        if (rename_stmt->renameType != OBJECT_PUBLICATION)
            PG_RETURN_NULL();
        publication_ddl = true;
    }
    else if (IsA(ev->parsetree, DropStmt))
    {
        drop_stmt = (DropStmt *)ev->parsetree;
        if (drop_stmt->removeType != OBJECT_PUBLICATION)
            PG_RETURN_NULL();
        publication_ddl = true;
    }
    else
        PG_RETURN_NULL();

    if (!publication_ddl)
        PG_RETURN_NULL();

    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "could not connect to SPI");

    if (!pgct_try_lock_registration(true))
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("cannot modify publication while another change "
                        "tracking administrative operation is in progress"),
                 errdetail("A bootstrap, registration or publication change "
                           "operation holds the change tracking coordination "
                           "lock."),
                 errhint("Retry after the concurrent operation finishes.")));

    if (pgct_get_consumer_publication_latest(&bound))
    {
        bool matches = false;

        if (alter_stmt != NULL)
            matches = strcmp(alter_stmt->pubname, bound) == 0;
        else if (rename_stmt != NULL)
            matches = pgct_pub_node_matches(rename_stmt->object, bound) ||
                      (rename_stmt->subname != NULL &&
                       strcmp(rename_stmt->subname, bound) == 0);
        else if (drop_stmt != NULL)
            matches = pgct_pub_node_matches((Node *)drop_stmt->objects, bound);

        if (matches)
            ereport(
                ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("cannot modify publication \"%s\" used by change "
                        "tracking",
                        bound),
                 errdetail("The publication is bound to persisted "
                           "synchronization state."),
                 errhint("Stop the consumer and follow the documented reset "
                         "procedure.")));
    }

    SPI_finish();
    PG_RETURN_NULL();
}

Datum pgct_protect_ddl(PG_FUNCTION_ARGS)
{
    int rc;
    bool isnull;
    Datum value;

    if (!CALLED_AS_EVENT_TRIGGER(fcinfo))
        elog(ERROR, "pgct_protect_ddl must be called as an event trigger");

    if (pgct_internal_ddl_depth > 0)
        PG_RETURN_NULL();

    CommandCounterIncrement();

    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "could not connect to SPI");

    rc = SPI_execute("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_extension "
                     "WHERE extname = 'pg_change_tracking')",
                     false, 1);
    if (rc != SPI_OK_SELECT || SPI_processed != 1)
        elog(ERROR, "could not inspect extension installation");

    value =
        SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
    if (isnull || !DatumGetBool(value))
    {
        SPI_finish();
        PG_RETURN_NULL();
    }

    pgct_check_ddl_invariants();
    SPI_finish();
    PG_RETURN_NULL();
}

Datum pgct_enable(PG_FUNCTION_ARGS)
{
    if (PG_ARGISNULL(0))
        ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        errmsg("relation cannot be null")));

    pgct_enable_internal(PG_GETARG_OID(0));
    PG_RETURN_VOID();
}

static void pgct_enable_internal(Oid relid)
{
    Relation rel;
    char *relname;
    char *nspname;
    Oid argtypes[1];
    Datum values[1];
    int rc;
    int ncols;
    int i;
    PgctKeyColumn *cols;
    int64 tracking_id;
    int64 activation_version;
    char *order_column;
    char *aux_table;
    char *change_function;
    StringInfoData ddl;

    rel = try_relation_open(relid, AccessShareLock);
    if (rel == NULL)
        ereport(ERROR, (errcode(ERRCODE_UNDEFINED_TABLE),
                        errmsg("relation with OID %u does not exist", relid)));

    pgct_check_owner(rel);

    if (rel->rd_rel->relkind != RELKIND_RELATION)
        ereport(ERROR, (errcode(ERRCODE_WRONG_OBJECT_TYPE),
                        errmsg("relation \"%s\" is not a table",
                               RelationGetRelationName(rel))));

    if (rel->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT)
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                        errmsg("only permanent tables can be tracked"),
                        errdetail("Relation \"%s\" is not a permanent table.",
                                  RelationGetRelationName(rel))));

    if (rel->rd_rel->relrowsecurity || rel->rd_rel->relforcerowsecurity)
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("row-level security is not supported for tracked "
                        "relations"),
                 errdetail("Relation \"%s\" has row-level security enabled.",
                           RelationGetRelationName(rel)),
                 errhint("Disable row-level security before enabling change "
                         "tracking.")));

    relname = pstrdup(RelationGetRelationName(rel));
    nspname = pstrdup(get_namespace_name(RelationGetNamespace(rel)));
    relation_close(rel, NoLock);

    pgct_internal_ddl_depth++;
    PG_TRY();
    {
        if (SPI_connect() != SPI_OK_CONNECT)
            elog(ERROR, "could not connect to SPI");

        if (!pgct_try_lock_registration(false))
            ereport(
                ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("cannot change tracked relations while another change "
                        "tracking administrative operation is in progress"),
                 errdetail("A bootstrap, registration or publication change "
                           "operation holds the change tracking coordination "
                           "lock."),
                 errhint("Retry after the concurrent operation finishes.")));
        pgct_reject_registered_state();

        argtypes[0] = OIDOID;
        values[0] = ObjectIdGetDatum(relid);
        rc = SPI_execute_with_args(
            "SELECT a.attnum, a.attname, a.atttypid, a.atttypmod, "
            "a.attcollation "
            "FROM pg_catalog.pg_index i "
            "CROSS JOIN LATERAL pg_catalog.unnest(i.indkey::smallint[]) "
            "WITH ORDINALITY AS k(attnum, ord) "
            "JOIN pg_catalog.pg_attribute a "
            "ON a.attrelid = i.indrelid AND a.attnum = k.attnum "
            "WHERE i.indrelid = $1 AND i.indisprimary AND i.indisvalid "
            "AND k.ord <= i.indnkeyatts "
            "ORDER BY k.ord",
            1, argtypes, values, NULL, true, 0);
        if (rc != SPI_OK_SELECT)
            elog(ERROR, "could not inspect primary key");

        ncols = (int)SPI_processed;
        if (ncols == 0)
            ereport(ERROR,
                    (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                     errmsg("relation \"%s\" has no primary key", relname),
                     errhint("Add a primary key to the table before enabling "
                             "change tracking.")));

        cols = palloc(sizeof(PgctKeyColumn) * ncols);
        for (i = 0; i < ncols; i++)
        {
            HeapTuple tuple = SPI_tuptable->vals[i];
            TupleDesc tupdesc = SPI_tuptable->tupdesc;
            bool isnull;
            Datum value;
            char *attname;

            value = SPI_getbinval(tuple, tupdesc, 1, &isnull);
            cols[i].attnum = DatumGetInt16(value);
            attname = SPI_getvalue(tuple, tupdesc, 2);
            if (attname == NULL)
                elog(ERROR, "primary key column name is null");
            cols[i].name = pstrdup(attname);

            value = SPI_getbinval(tuple, tupdesc, 3, &isnull);
            cols[i].type_oid = DatumGetObjectId(value);
            value = SPI_getbinval(tuple, tupdesc, 4, &isnull);
            cols[i].type_mod = DatumGetInt32(value);
            value = SPI_getbinval(tuple, tupdesc, 5, &isnull);
            cols[i].collation_oid = DatumGetObjectId(value);

            if (pgct_name_is_reserved(cols[i].name))
                ereport(
                    ERROR,
                    (errcode(ERRCODE_DUPLICATE_COLUMN),
                     errmsg("primary key column \"%s\" collides with a "
                            "change tracking control column",
                            cols[i].name),
                     errdetail("The columns change_version and "
                               "change_operation are reserved in the typed "
                               "tracking result."),
                     errhint("Rename the primary key column before enabling "
                             "change tracking.")));

            if (cols[i].attnum <= 0)
                ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                                errmsg("primary key of relation \"%s\" uses an "
                                       "unsupported expression",
                                       relname)));

            cols[i].type_name =
                format_type_with_typemod(cols[i].type_oid, cols[i].type_mod);
            cols[i].collation_name =
                OidIsValid(cols[i].collation_oid)
                    ? generate_collation_name(cols[i].collation_oid)
                    : NULL;
        }

        order_column = pgct_choose_aux_column(cols, ncols, "_pgct_order");

        rc = SPI_execute("UPDATE _change_tracking.state "
                         "SET last_version = last_version + 1, "
                         "last_tracking_id = last_tracking_id + 1 "
                         "RETURNING last_version, last_tracking_id",
                         false, 1);
        if (rc != SPI_OK_UPDATE_RETURNING || SPI_processed != 1)
            elog(ERROR, "could not allocate change tracking version");

        {
            bool isnull;

            activation_version = DatumGetInt64(SPI_getbinval(
                SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
            tracking_id = DatumGetInt64(SPI_getbinval(
                SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull));
        }

        argtypes[0] = OIDOID;
        values[0] = ObjectIdGetDatum(relid);
        rc =
            SPI_execute_with_args("SELECT tracking_id FROM "
                                  "_change_tracking.relations WHERE relid = $1",
                                  1, argtypes, values, NULL, true, 0);
        if (rc != SPI_OK_SELECT)
            elog(ERROR, "could not inspect tracked relations");
        if (SPI_processed > 0)
            ereport(
                ERROR,
                (errcode(ERRCODE_DUPLICATE_OBJECT),
                 errmsg("relation \"%s\" is already tracked", relname),
                 errdetail("Change tracking is already enabled for this "
                           "relation."),
                 errhint("Disable change tracking before enabling it again.")));

        pgct_insert_version_row(activation_version);

        aux_table = psprintf("track_%" PRId64, tracking_id);
        change_function = psprintf("changes_%" PRId64, tracking_id);

        {
            Oid ins_types[8] = {INT8OID, OIDOID,  TEXTOID, TEXTOID,
                                INT8OID, TEXTOID, TEXTOID, TEXTOID};
            Datum ins_values[8];

            ins_values[0] = Int64GetDatum(tracking_id);
            ins_values[1] = ObjectIdGetDatum(relid);
            ins_values[2] = CStringGetTextDatum(nspname);
            ins_values[3] = CStringGetTextDatum(relname);
            ins_values[4] = Int64GetDatum(activation_version);
            ins_values[5] = CStringGetTextDatum(aux_table);
            ins_values[6] = CStringGetTextDatum(change_function);
            ins_values[7] = CStringGetTextDatum(order_column);

            rc = SPI_execute_with_args(
                "INSERT INTO _change_tracking.relations "
                "(tracking_id, relid, schema_name, table_name, base_version, "
                "aux_table, change_function, order_column) "
                "VALUES ($1, $2, $3::name, $4::name, $5, $6::name, $7::name, "
                "$8::name)",
                8, ins_types, ins_values, NULL, false, 0);
            if (rc != SPI_OK_INSERT)
                elog(ERROR, "could not register tracked relation");
        }

        for (i = 0; i < ncols; i++)
        {
            Oid ins_types[7] = {INT8OID, INT2OID, TEXTOID, INT2OID,
                                OIDOID,  INT4OID, OIDOID};
            Datum ins_values[7];

            ins_values[0] = Int64GetDatum(tracking_id);
            ins_values[1] = Int16GetDatum((int16)(i + 1));
            ins_values[2] = CStringGetTextDatum(cols[i].name);
            ins_values[3] = Int16GetDatum(cols[i].attnum);
            ins_values[4] = ObjectIdGetDatum(cols[i].type_oid);
            ins_values[5] = Int32GetDatum(cols[i].type_mod);
            ins_values[6] = ObjectIdGetDatum(cols[i].collation_oid);

            rc = SPI_execute_with_args(
                "INSERT INTO _change_tracking.key_columns "
                "(tracking_id, position, column_name, attnum, type_oid, "
                "type_mod, "
                "collation_oid) "
                "VALUES ($1, $2, $3::name, $4, $5, $6, $7)",
                7, ins_types, ins_values, NULL, false, 0);
            if (rc != SPI_OK_INSERT)
                elog(ERROR, "could not register primary key column");
        }

        initStringInfo(&ddl);
        appendStringInfo(&ddl, "CREATE TABLE _change_tracking.%s (",
                         quote_identifier(aux_table));
        for (i = 0; i < ncols; i++)
        {
            appendStringInfo(&ddl, "%s%s %s", i > 0 ? ", " : "",
                             quote_identifier(cols[i].name), cols[i].type_name);
            if (cols[i].collation_name != NULL)
                appendStringInfo(&ddl, " COLLATE %s", cols[i].collation_name);
            appendStringInfoString(&ddl, " NOT NULL");
        }
        appendStringInfo(
            &ddl,
            ", change_version bigint NOT NULL, "
            "change_operation char(1) NOT NULL, %s bigint NOT NULL, "
            "CHECK (change_operation IN ('I', 'U', 'D')))",
            quote_identifier(order_column));

        rc = SPI_execute(ddl.data, false, 0);
        if (rc != SPI_OK_UTILITY)
            elog(ERROR, "could not create auxiliary change tracking table");

        {
            char *add_sql;

            add_sql = psprintf("ALTER EXTENSION pg_change_tracking ADD TABLE "
                               "_change_tracking.%s",
                               quote_identifier(aux_table));
            rc = SPI_execute(add_sql, false, 0);
            if (rc != SPI_OK_UTILITY)
                elog(ERROR, "could not add auxiliary table to extension");
        }

        pgct_create_typed_objects(relid, cols, ncols, aux_table, order_column,
                                  change_function);

        {
            Oid ins_types[2] = {INT8OID, OIDOID};
            Datum ins_values[2];

            ins_values[0] = Int64GetDatum(tracking_id);
            ins_values[1] = ObjectIdGetDatum(relid);
            rc = SPI_execute_with_args(
                "INSERT INTO _change_tracking.relation_columns "
                "(tracking_id, position, attnum, column_name, type_oid, "
                "type_mod, collation_oid, is_key) "
                "SELECT $1, "
                "(row_number() OVER (ORDER BY a.attnum))::smallint, "
                "a.attnum, a.attname, a.atttypid, a.atttypmod, "
                "a.attcollation, "
                "EXISTS (SELECT 1 FROM _change_tracking.key_columns kc "
                "WHERE kc.tracking_id = $1 AND kc.attnum = a.attnum) "
                "FROM pg_catalog.pg_attribute a "
                "WHERE a.attrelid = $2 AND a.attnum > 0 "
                "AND NOT a.attisdropped AND a.attgenerated = '' "
                "ORDER BY a.attnum",
                2, ins_types, ins_values, NULL, false, 0);
            if (rc != SPI_OK_INSERT)
                elog(ERROR, "could not register relation columns");
        }

        SPI_finish();
    }
    PG_FINALLY();
    {
        pgct_internal_ddl_depth--;
    }
    PG_END_TRY();
}

Datum pgct_disable(PG_FUNCTION_ARGS)
{
    Oid relid;
    Relation rel;
    char *relname;
    Oid argtypes[1];
    Datum values[1];
    int rc;
    int64 tracking_id;
    char *aux_table;
    char *change_function;
    char *sql;

    if (PG_ARGISNULL(0))
        ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        errmsg("relation cannot be null")));

    relid = PG_GETARG_OID(0);
    rel = try_relation_open(relid, AccessShareLock);
    if (rel == NULL)
        ereport(ERROR, (errcode(ERRCODE_UNDEFINED_TABLE),
                        errmsg("relation with OID %u does not exist", relid)));

    pgct_check_owner(rel);
    relname = pstrdup(RelationGetRelationName(rel));
    relation_close(rel, NoLock);

    pgct_internal_ddl_depth++;
    PG_TRY();
    {
        if (SPI_connect() != SPI_OK_CONNECT)
            elog(ERROR, "could not connect to SPI");

        if (!pgct_try_lock_registration(false))
            ereport(
                ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("cannot change tracked relations while another change "
                        "tracking administrative operation is in progress"),
                 errdetail("A bootstrap, registration or publication change "
                           "operation holds the change tracking coordination "
                           "lock."),
                 errhint("Retry after the concurrent operation finishes.")));
        pgct_reject_registered_state();

        rc = SPI_execute(
            "SELECT last_version FROM _change_tracking.state FOR UPDATE", false,
            1);
        if (rc != SPI_OK_SELECT || SPI_processed != 1)
            elog(ERROR, "could not lock change tracking state");

        argtypes[0] = OIDOID;
        values[0] = ObjectIdGetDatum(relid);
        rc = SPI_execute_with_args(
            "SELECT tracking_id, aux_table, change_function "
            "FROM _change_tracking.relations WHERE relid = $1",
            1, argtypes, values, NULL, true, 0);
        if (rc != SPI_OK_SELECT)
            elog(ERROR, "could not inspect tracked relation");
        if (SPI_processed == 0)
            ereport(ERROR,
                    (errcode(ERRCODE_UNDEFINED_OBJECT),
                     errmsg("relation \"%s\" is not tracked", relname),
                     errhint("Enable change tracking before disabling it.")));

        {
            HeapTuple tuple = SPI_tuptable->vals[0];
            TupleDesc tupdesc = SPI_tuptable->tupdesc;
            bool isnull;
            char *value;

            tracking_id =
                DatumGetInt64(SPI_getbinval(tuple, tupdesc, 1, &isnull));
            value = SPI_getvalue(tuple, tupdesc, 2);
            if (value == NULL)
                elog(ERROR, "auxiliary table name is null");
            aux_table = pstrdup(value);
            value = SPI_getvalue(tuple, tupdesc, 3);
            if (value == NULL)
                elog(ERROR, "tracking function name is null");
            change_function = pstrdup(value);
        }

        pgct_drop_tracking_objects(change_function);

        sql = psprintf("ALTER EXTENSION pg_change_tracking DROP TABLE "
                       "_change_tracking.%s",
                       quote_identifier(aux_table));
        rc = SPI_execute(sql, false, 0);
        if (rc != SPI_OK_UTILITY)
            elog(ERROR, "could not remove auxiliary table from extension");

        sql = psprintf("DROP TABLE _change_tracking.%s",
                       quote_identifier(aux_table));
        rc = SPI_execute(sql, false, 0);
        if (rc != SPI_OK_UTILITY)
            elog(ERROR, "could not drop auxiliary change tracking table");

        argtypes[0] = INT8OID;
        values[0] = Int64GetDatum(tracking_id);
        rc = SPI_execute_with_args(
            "DELETE FROM _change_tracking.relations WHERE tracking_id = $1", 1,
            argtypes, values, NULL, false, 0);
        if (rc != SPI_OK_DELETE)
            elog(ERROR, "could not remove tracked relation");

        SPI_finish();
    }
    PG_FINALLY();
    {
        pgct_internal_ddl_depth--;
    }
    PG_END_TRY();

    PG_RETURN_VOID();
}

Datum pgct_configure(PG_FUNCTION_ARGS)
{
    bool retention_null = PG_ARGISNULL(0);
    Interval *retention = NULL;
    Oid argtypes[1] = {INTERVALOID};
    Datum values[1];
    char nulls[1];
    int rc;

    pgct_require_superuser("change_tracking.configure()");

    if (!retention_null)
    {
        Interval zero = {0, 0, 0};

        retention = DatumGetIntervalP(PG_GETARG_DATUM(0));
        if (!DatumGetBool(DirectFunctionCall2(interval_gt,
                                              IntervalPGetDatum(retention),
                                              IntervalPGetDatum(&zero))))
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                     errmsg("change_retention must be greater than zero")));
    }

    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "could not connect to SPI");

    nulls[0] = retention_null ? 'n' : ' ';
    values[0] = retention_null ? (Datum)0 : IntervalPGetDatum(retention);

    rc = SPI_execute_with_args(
        "UPDATE _change_tracking.state "
        "SET change_retention = COALESCE($1, change_retention)",
        1, argtypes, values, nulls, false, 0);
    if (rc != SPI_OK_UPDATE)
        elog(ERROR, "could not update change tracking configuration");

    SPI_finish();
    PG_RETURN_VOID();
}

static int64 pgct_cleanup_batch(int32 max_versions)
{
    int64 cleaned_through;
    int64 target;
    int64 batch_end;
    int rc;
    bool isnull;
    Datum value;
    Oid argtypes[2];
    Datum values[2];
    char **aux_tables;
    int aux_count;
    int i;

    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "could not connect to SPI");

    rc = SPI_execute(
        "SELECT cleaned_through FROM _change_tracking.state FOR UPDATE", false,
        1);
    if (rc != SPI_OK_SELECT || SPI_processed != 1)
        elog(ERROR, "could not lock change tracking state");

    value =
        SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
    if (isnull)
        elog(ERROR, "cleaned version is null");
    cleaned_through = DatumGetInt64(value);

    rc = SPI_execute_with_args(
        "UPDATE _change_tracking.versions SET committed_at = "
        "pg_catalog.clock_timestamp() "
        "WHERE committed_at IS NULL AND created_xid IS DISTINCT FROM "
        "pg_catalog.pg_current_xact_id_if_assigned() AND version IN "
        "(SELECT version FROM _change_tracking.versions "
        "WHERE version > $1 ORDER BY version LIMIT $2)",
        2, (Oid[]){INT8OID, INT4OID},
        (Datum[]){Int64GetDatum(cleaned_through), Int32GetDatum(max_versions)},
        NULL, false, 0);
    if (rc != SPI_OK_UPDATE)
        elog(ERROR, "could not mark committed versions");

    rc = SPI_execute_with_args(
        "WITH cfg AS ("
        "SELECT cleaned_through AS w, change_retention AS ret "
        "FROM _change_tracking.state"
        "), ordered AS ("
        "SELECT v.version, v.committed_at, "
        "row_number() OVER (ORDER BY v.version) AS rn, cfg.w, cfg.ret "
        "FROM (SELECT version, committed_at FROM _change_tracking.versions "
        "WHERE version > (SELECT cleaned_through FROM _change_tracking.state) "
        "ORDER BY version LIMIT $1) v CROSS JOIN cfg "
        ") "
        "SELECT COALESCE("
        "(SELECT MIN(CASE WHEN version <> w + rn "
        "OR committed_at IS NULL "
        "OR committed_at > pg_catalog.now() - ret "
        "THEN w + rn - 1 END) FROM ordered), "
        "(SELECT GREATEST(w, COALESCE("
        "(SELECT MAX(version) FROM ordered), w)) FROM cfg))",
        1, (Oid[]){INT4OID}, (Datum[]){Int32GetDatum(max_versions)}, NULL, true,
        1);
    if (rc != SPI_OK_SELECT || SPI_processed != 1)
        elog(ERROR, "could not calculate cleanup target");

    value =
        SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
    if (isnull)
        elog(ERROR, "cleanup target is null");
    target = DatumGetInt64(value);

    if (target <= cleaned_through)
    {
        SPI_finish();
        return 0;
    }

    if ((int64)max_versions > target - cleaned_through)
        batch_end = target;
    else
        batch_end = cleaned_through + (int64)max_versions;

    rc = SPI_execute("SELECT aux_table FROM _change_tracking.relations "
                     "ORDER BY tracking_id",
                     true, 0);
    if (rc != SPI_OK_SELECT)
        elog(ERROR, "could not list auxiliary change tracking tables");

    aux_count = (int)SPI_processed;
    aux_tables = aux_count > 0 ? palloc(sizeof(char *) * aux_count) : NULL;
    for (i = 0; i < aux_count; i++)
    {
        char *name =
            SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1);

        if (name == NULL)
            elog(ERROR, "auxiliary table name is null");
        aux_tables[i] = pstrdup(name);
    }

    argtypes[0] = INT8OID;
    argtypes[1] = INT8OID;
    values[0] = Int64GetDatum(cleaned_through);
    values[1] = Int64GetDatum(batch_end);

    for (i = 0; i < aux_count; i++)
    {
        char *sql;

        sql = psprintf("DELETE FROM _change_tracking.%s "
                       "WHERE change_version > $1 AND change_version <= $2",
                       quote_identifier(aux_tables[i]));
        rc = SPI_execute_with_args(sql, 2, argtypes, values, NULL, false, 0);
        if (rc != SPI_OK_DELETE)
            elog(ERROR, "could not clean auxiliary change tracking table");
    }

    rc = SPI_execute_with_args("DELETE FROM _change_tracking.versions "
                               "WHERE version > $1 AND version <= $2",
                               2, argtypes, values, NULL, false, 0);
    if (rc != SPI_OK_DELETE)
        elog(ERROR, "could not clean change tracking versions");

    argtypes[0] = INT8OID;
    values[0] = Int64GetDatum(batch_end);
    rc = SPI_execute_with_args(
        "UPDATE _change_tracking.state SET cleaned_through = $1", 1, argtypes,
        values, NULL, false, 0);
    if (rc != SPI_OK_UPDATE)
        elog(ERROR, "could not advance cleaned change tracking version");

    SPI_finish();
    return batch_end - cleaned_through;
}

Datum pgct_cleanup(PG_FUNCTION_ARGS)
{
    int32 max_versions;

    pgct_require_superuser("change_tracking.cleanup()");

    if (PG_ARGISNULL(0))
        ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        errmsg("max_versions cannot be null")));
    max_versions = PG_GETARG_INT32(0);
    if (max_versions <= 0)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("max_versions must be greater than zero")));

    PG_RETURN_INT64(pgct_cleanup_batch(max_versions));
}

Datum pgct_current_version(PG_FUNCTION_ARGS)
{
    int64 version;

    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "could not connect to SPI");
    pgct_require_ready_state_spi();
    version = pgct_get_current_version_spi();
    SPI_finish();
    PG_RETURN_INT64(version);
}

Datum pgct_min_valid_version(PG_FUNCTION_ARGS)
{
    Oid relid;
    char *relname = NULL;
    int64 base_version;
    int64 cleaned_through;
    int64 result;

    if (PG_ARGISNULL(0))
        ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        errmsg("relation cannot be null")));
    relid = PG_GETARG_OID(0);

    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "could not connect to SPI");

    pgct_find_tracking_relation(relid, &relname, &base_version,
                                &cleaned_through);
    pgct_assert_readable(relid, relname);
    pgct_require_ready_state_spi();
    result = base_version > cleaned_through ? base_version : cleaned_through;
    SPI_finish();
    PG_RETURN_INT64(result);
}

Datum pgct_validate_read(PG_FUNCTION_ARGS)
{
    Oid relid;
    int64 since_version;
    char *relname = NULL;
    int64 base_version;
    int64 cleaned_through;
    int64 min_valid;
    int64 current;

    if (PG_ARGISNULL(0))
        ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        errmsg("relation cannot be null")));
    if (PG_ARGISNULL(1))
        ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        errmsg("checkpoint version cannot be null")));
    relid = PG_GETARG_OID(0);
    since_version = PG_GETARG_INT64(1);

    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "could not connect to SPI");

    pgct_find_tracking_relation(relid, &relname, &base_version,
                                &cleaned_through);
    pgct_assert_readable(relid, relname);
    pgct_require_ready_state_spi();

    if (since_version < 0)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("checkpoint version must not be negative"),
                        errdetail("Received checkpoint %lld.",
                                  (long long)since_version)));

    min_valid = base_version > cleaned_through ? base_version : cleaned_through;
    current = pgct_get_current_version_spi();

    if (since_version < min_valid)
        ereport(
            ERROR,
            (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
             errmsg("checkpoint version %lld is no longer valid for "
                    "relation \"%s\"",
                    (long long)since_version, relname),
             errdetail("Minimum valid version is %lld.", (long long)min_valid),
             errhint("Perform a full reload of the tracked relation.")));

    if (since_version > current)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("checkpoint version %lld is greater than current "
                        "version %lld",
                        (long long)since_version, (long long)current),
                 errdetail("A checkpoint cannot be ahead of the current "
                           "committed version.")));

    SPI_finish();
    PG_RETURN_VOID();
}
