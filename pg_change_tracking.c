#include "postgres.h"

#include "access/relation.h"
#include "access/xact.h"
#include "catalog/pg_class.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "commands/event_trigger.h"
#include "commands/trigger.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "nodes/value.h"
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
#include "utils/typcache.h"

#include <inttypes.h>

PG_MODULE_MAGIC;

PG_FUNCTION_INFO_V1(pgct_enable);
PG_FUNCTION_INFO_V1(pgct_enable_logical);
PG_FUNCTION_INFO_V1(pgct_disable);
PG_FUNCTION_INFO_V1(pgct_capture);
PG_FUNCTION_INFO_V1(pgct_current_version);
PG_FUNCTION_INFO_V1(pgct_min_valid_version);
PG_FUNCTION_INFO_V1(pgct_validate_read);
PG_FUNCTION_INFO_V1(pgct_configure);
PG_FUNCTION_INFO_V1(pgct_cleanup);
PG_FUNCTION_INFO_V1(pgct_no_truncate);
PG_FUNCTION_INFO_V1(pgct_protect_ddl);
PG_FUNCTION_INFO_V1(pgct_on_ddl_start);

Datum pgct_enable(PG_FUNCTION_ARGS);
Datum pgct_enable_logical(PG_FUNCTION_ARGS);
Datum pgct_disable(PG_FUNCTION_ARGS);
Datum pgct_capture(PG_FUNCTION_ARGS);
Datum pgct_current_version(PG_FUNCTION_ARGS);
Datum pgct_min_valid_version(PG_FUNCTION_ARGS);
Datum pgct_validate_read(PG_FUNCTION_ARGS);
Datum pgct_configure(PG_FUNCTION_ARGS);
Datum pgct_cleanup(PG_FUNCTION_ARGS);
Datum pgct_no_truncate(PG_FUNCTION_ARGS);
Datum pgct_protect_ddl(PG_FUNCTION_ARGS);
Datum pgct_on_ddl_start(PG_FUNCTION_ARGS);

void _PG_init(void);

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

typedef struct PgctCaptureColumn
{
    AttrNumber attnum;
    char *name;
    Oid type_oid;
    Oid collation_oid;
} PgctCaptureColumn;

static int64 pgct_tx_version = 0;
static SubTransactionId pgct_version_subxid = InvalidSubTransactionId;
#define PGCT_CLEANUP_DEFAULT_BATCH 1000

static int64 pgct_tx_order = 0;
static bool pgct_callbacks_registered = false;
static int pgct_internal_ddl_depth = 0;

static void pgct_check_owner(Relation rel);
static void pgct_require_superuser(const char *function_name);
static void pgct_check_ddl_invariants(void);
static int64 pgct_cleanup_batch(int32 max_versions);
static bool pgct_name_is_reserved(const char *name);
static bool pgct_key_name_exists(PgctKeyColumn *cols, int ncols,
                                 const char *name);
static char *pgct_choose_aux_column(PgctKeyColumn *cols, int ncols,
                                    const char *base);
static void pgct_insert_version_row(int64 version);
static int64 pgct_get_or_allocate_version(void);
static int64 pgct_next_order(void);
static int64 pgct_get_current_version_spi(void);
static void pgct_assert_readable(Oid relid, const char *relname);
static void pgct_find_tracking_relation(Oid relid, char **relname,
                                        int64 *base_version,
                                        int64 *cleaned_through);
static Oid pgct_find_regprocedure_oid(const char *signature);
static Oid pgct_find_regtype_oid(const char *name);
static bool pgct_is_extension_member(Oid classid, Oid objid);
static void pgct_drop_tracking_objects(const char *function_name);
static void pgct_enable_internal(Oid relid, bool logical);
static void pgct_create_typed_objects(Oid relid, PgctKeyColumn *cols, int ncols,
                                      const char *aux_table,
                                      const char *order_column,
                                      const char *change_function);
static void pgct_append_key_list(StringInfo buf, PgctKeyColumn *cols, int ncols,
                                 const char *alias);
static void pgct_capture_event(const char *aux_table, const char *order_column,
                               PgctCaptureColumn *cols, int ncols,
                               Datum *values, int64 version, char operation);
static bool pgct_key_values_equal(PgctCaptureColumn *cols, int ncols,
                                  Datum *oldvals, bool *oldnulls,
                                  Datum *newvals, bool *newnulls);
static void pgct_fetch_key_values(TupleDesc tupdesc, HeapTuple tuple,
                                  PgctCaptureColumn *cols, int ncols,
                                  Datum *values, bool *nulls);
static void pgct_xact_callback(XactEvent event, void *arg);
static void pgct_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
                                  SubTransactionId parentSubid, void *arg);

void _PG_init(void)
{
    if (!pgct_callbacks_registered)
    {
        RegisterXactCallback(pgct_xact_callback, NULL);
        RegisterSubXactCallback(pgct_subxact_callback, NULL);
        pgct_callbacks_registered = true;
    }
}

static void pgct_xact_callback(XactEvent event, void *arg)
{
    switch (event)
    {
    case XACT_EVENT_COMMIT:
    case XACT_EVENT_PARALLEL_COMMIT:
    case XACT_EVENT_ABORT:
    case XACT_EVENT_PARALLEL_ABORT:
    case XACT_EVENT_PREPARE:
        pgct_tx_version = 0;
        pgct_version_subxid = InvalidSubTransactionId;
        pgct_tx_order = 0;
        pgct_internal_ddl_depth = 0;
        break;
    default:
        break;
    }
}

static void pgct_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
                                  SubTransactionId parentSubid, void *arg)
{
    if (event == SUBXACT_EVENT_COMMIT_SUB && pgct_tx_version != 0 &&
        pgct_version_subxid == mySubid)
        pgct_version_subxid = parentSubid;

    if (event != SUBXACT_EVENT_ABORT_SUB)
        return;

    pgct_internal_ddl_depth = 0;
    if (pgct_tx_version != 0 && pgct_version_subxid == mySubid)
    {
        pgct_tx_version = 0;
        pgct_version_subxid = InvalidSubTransactionId;
    }
}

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

static int64 pgct_get_or_allocate_version(void)
{
    int rc;
    bool isnull;
    Datum value;

    if (pgct_tx_version != 0)
        return pgct_tx_version;

    rc = SPI_execute(
        "UPDATE _change_tracking.state "
        "SET last_version = last_version + 1 RETURNING last_version",
        false, 1);
    if (rc != SPI_OK_UPDATE_RETURNING || SPI_processed != 1)
        elog(ERROR, "could not allocate change tracking version");

    value =
        SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
    if (isnull)
        elog(ERROR, "allocated change tracking version is null");
    pgct_tx_version = DatumGetInt64(value);
    pgct_version_subxid = GetCurrentSubTransactionId();
    pgct_insert_version_row(pgct_tx_version);
    return pgct_tx_version;
}

static int64 pgct_next_order(void)
{
    pgct_tx_order++;
    return pgct_tx_order;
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

static void pgct_capture_event(const char *aux_table, const char *order_column,
                               PgctCaptureColumn *cols, int ncols,
                               Datum *values, int64 version, char operation)
{
    StringInfoData sql;
    Oid *argtypes;
    Datum *args;
    int nargs = ncols + 2;
    int i;
    int rc;

    initStringInfo(&sql);
    appendStringInfo(&sql, "INSERT INTO _change_tracking.%s (",
                     quote_identifier(aux_table));
    for (i = 0; i < ncols; i++)
    {
        appendStringInfo(&sql, "%s, ", quote_identifier(cols[i].name));
    }
    appendStringInfo(&sql, "change_version, change_operation, %s) VALUES (",
                     quote_identifier(order_column));
    for (i = 0; i < ncols; i++)
        appendStringInfo(&sql, "$%d, ", i + 1);
    appendStringInfo(&sql, "$%d, '%c', $%d)", ncols + 1, operation, ncols + 2);

    argtypes = palloc(sizeof(Oid) * nargs);
    args = palloc(sizeof(Datum) * nargs);
    for (i = 0; i < ncols; i++)
    {
        argtypes[i] = cols[i].type_oid;
        args[i] = values[i];
    }
    argtypes[ncols] = INT8OID;
    args[ncols] = Int64GetDatum(version);
    argtypes[ncols + 1] = INT8OID;
    args[ncols + 1] = Int64GetDatum(pgct_next_order());

    rc = SPI_execute_with_args(sql.data, nargs, argtypes, args, NULL, false, 0);
    if (rc != SPI_OK_INSERT)
        elog(ERROR, "could not capture change tracking event");
}

static void pgct_fetch_key_values(TupleDesc tupdesc, HeapTuple tuple,
                                  PgctCaptureColumn *cols, int ncols,
                                  Datum *values, bool *nulls)
{
    int i;

    if (tuple == NULL)
        elog(ERROR, "trigger tuple is null");
    for (i = 0; i < ncols; i++)
        values[i] = heap_getattr(tuple, cols[i].attnum, tupdesc, &nulls[i]);
}

static bool pgct_key_values_equal(PgctCaptureColumn *cols, int ncols,
                                  Datum *oldvals, bool *oldnulls,
                                  Datum *newvals, bool *newnulls)
{
    int i;

    for (i = 0; i < ncols; i++)
    {
        TypeCacheEntry *typentry;

        if (oldnulls[i] || newnulls[i])
        {
            if (oldnulls[i] != newnulls[i])
                return false;
            continue;
        }

        typentry = lookup_type_cache(cols[i].type_oid, TYPECACHE_EQ_OPR_FINFO);
        if (!OidIsValid(typentry->eq_opr_finfo.fn_oid))
            elog(ERROR, "primary key type does not support equality");

        if (!DatumGetBool(FunctionCall2Coll(&typentry->eq_opr_finfo,
                                            cols[i].collation_oid, oldvals[i],
                                            newvals[i])))
            return false;
    }
    return true;
}

Datum pgct_capture(PG_FUNCTION_ARGS)
{
    TriggerData *trigdata;
    Relation rel;
    TupleDesc tupdesc;
    Oid relid;
    bool is_insert;
    bool is_update;
    bool is_delete;
    Oid argtypes[1];
    Datum values[1];
    int rc;
    char *aux_table;
    char *order_column;
    bool isnull;
    Datum value;
    int ncols;
    int i;
    PgctCaptureColumn *cols;
    Datum *oldvals;
    bool *oldnulls;
    Datum *newvals;
    bool *newnulls;
    int64 version;

    if (!CALLED_AS_TRIGGER(fcinfo))
        elog(ERROR, "pgct_capture must be called as a trigger");

    trigdata = (TriggerData *)fcinfo->context;
    if (!TRIGGER_FIRED_AFTER(trigdata->tg_event) ||
        !TRIGGER_FIRED_FOR_ROW(trigdata->tg_event))
        elog(ERROR, "pgct_capture must be an AFTER ROW trigger");

    is_insert = TRIGGER_FIRED_BY_INSERT(trigdata->tg_event);
    is_update = TRIGGER_FIRED_BY_UPDATE(trigdata->tg_event);
    is_delete = TRIGGER_FIRED_BY_DELETE(trigdata->tg_event);
    if (!is_insert && !is_update && !is_delete)
        elog(ERROR, "unsupported trigger event");

    rel = trigdata->tg_relation;
    relid = RelationGetRelid(rel);
    tupdesc = RelationGetDescr(rel);

    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "could not connect to SPI");

    argtypes[0] = OIDOID;
    values[0] = ObjectIdGetDatum(relid);
    rc = SPI_execute_with_args(
        "SELECT k.attnum, k.column_name, k.type_oid, k.collation_oid, "
        "r.aux_table, r.order_column FROM _change_tracking.relations r "
        "JOIN _change_tracking.key_columns k ON k.tracking_id = r.tracking_id "
        "WHERE r.relid = $1 ORDER BY k.position",
        1, argtypes, values, NULL, true, 0);
    if (rc != SPI_OK_SELECT)
        elog(ERROR, "could not inspect tracked relation");
    ncols = (int)SPI_processed;
    if (ncols == 0)
        ereport(ERROR,
                (errcode(ERRCODE_UNDEFINED_OBJECT),
                 errmsg("trigger fired for an untracked relation"),
                 errdetail("Relation OID %u is not registered or has no key.",
                           relid)));
    aux_table = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 5);
    order_column =
        SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 6);
    if (aux_table == NULL || order_column == NULL)
        elog(ERROR, "tracking table metadata is null");
    aux_table = pstrdup(aux_table);
    order_column = pstrdup(order_column);

    cols = palloc(sizeof(PgctCaptureColumn) * ncols);
    for (i = 0; i < ncols; i++)
    {
        HeapTuple tuple = SPI_tuptable->vals[i];
        TupleDesc desc = SPI_tuptable->tupdesc;
        char *text;

        value = SPI_getbinval(tuple, desc, 1, &isnull);
        cols[i].attnum = DatumGetInt16(value);
        text = SPI_getvalue(tuple, desc, 2);
        if (text == NULL)
            elog(ERROR, "primary key column name is null");
        cols[i].name = pstrdup(text);
        value = SPI_getbinval(tuple, desc, 3, &isnull);
        cols[i].type_oid = DatumGetObjectId(value);
        value = SPI_getbinval(tuple, desc, 4, &isnull);
        cols[i].collation_oid = DatumGetObjectId(value);
    }

    version = pgct_get_or_allocate_version();

    oldvals = palloc(sizeof(Datum) * ncols);
    oldnulls = palloc(sizeof(bool) * ncols);
    newvals = palloc(sizeof(Datum) * ncols);
    newnulls = palloc(sizeof(bool) * ncols);

    if (is_insert)
    {
        pgct_fetch_key_values(tupdesc, trigdata->tg_trigtuple, cols, ncols,
                              newvals, newnulls);
        pgct_capture_event(aux_table, order_column, cols, ncols, newvals,
                           version, 'I');
    }
    else if (is_delete)
    {
        pgct_fetch_key_values(tupdesc, trigdata->tg_trigtuple, cols, ncols,
                              oldvals, oldnulls);
        pgct_capture_event(aux_table, order_column, cols, ncols, oldvals,
                           version, 'D');
    }
    else
    {
        pgct_fetch_key_values(tupdesc, trigdata->tg_trigtuple, cols, ncols,
                              oldvals, oldnulls);
        pgct_fetch_key_values(tupdesc, trigdata->tg_newtuple, cols, ncols,
                              newvals, newnulls);
        if (pgct_key_values_equal(cols, ncols, oldvals, oldnulls, newvals,
                                  newnulls))
        {
            pgct_capture_event(aux_table, order_column, cols, ncols, newvals,
                               version, 'U');
        }
        else
        {
            pgct_capture_event(aux_table, order_column, cols, ncols, oldvals,
                               version, 'D');
            pgct_capture_event(aux_table, order_column, cols, ncols, newvals,
                               version, 'I');
        }
    }

    SPI_finish();

    if (is_update)
        return PointerGetDatum(trigdata->tg_newtuple);
    return PointerGetDatum(trigdata->tg_trigtuple);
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
        "AND pg_catalog.to_regclass('_change_tracking.logical_relations') "
        "IS NOT NULL "
        "AND pg_catalog.to_regclass('_change_tracking.logical_columns') "
        "IS NOT NULL "
        "AND pg_catalog.to_regclass('_change_tracking.logical_state') "
        "IS NOT NULL "
        "AND pg_catalog.to_regprocedure('_change_tracking.capture()') "
        "IS NOT NULL "
        "AND pg_catalog.to_regprocedure('_change_tracking.no_truncate()') "
        "IS NOT NULL "
        "AND pg_catalog.to_regprocedure("
        "'_change_tracking.validate_read(oid,bigint)') IS NOT NULL "
        "AND pg_catalog.to_regprocedure("
        "'_change_tracking.protect_ddl()') IS NOT NULL "
        "AND pg_catalog.to_regprocedure("
        "'_change_tracking.on_ddl_start()') IS NOT NULL",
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
        "WHEN lr.tracking_id IS NULL AND NOT EXISTS ("
        "SELECT 1 FROM pg_catalog.pg_trigger t "
        "WHERE t.tgrelid = r.relid AND t.tgname = '_pgct_capture' "
        "AND t.tgenabled = 'O' AND t.tgfoid = ("
        "SELECT p.oid FROM pg_catalog.pg_proc p "
        "JOIN pg_catalog.pg_namespace pn ON pn.oid = p.pronamespace "
        "WHERE pn.nspname = '_change_tracking' AND p.proname = 'capture' "
        "AND p.pronargs = 0)) "
        "THEN 'capture trigger is missing or disabled' "
        "WHEN lr.tracking_id IS NULL AND NOT EXISTS ("
        "SELECT 1 FROM pg_catalog.pg_trigger t "
        "WHERE t.tgrelid = r.relid AND t.tgname = '_pgct_no_truncate' "
        "AND t.tgenabled = 'O' AND t.tgfoid = ("
        "SELECT p.oid FROM pg_catalog.pg_proc p "
        "JOIN pg_catalog.pg_namespace pn ON pn.oid = p.pronamespace "
        "WHERE pn.nspname = '_change_tracking' AND p.proname = 'no_truncate' "
        "AND p.pronargs = 0)) "
        "THEN 'truncate protection trigger is missing or disabled' "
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
        "LEFT JOIN _change_tracking.logical_relations lr "
        "ON lr.tracking_id = r.tracking_id "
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
}

Datum pgct_no_truncate(PG_FUNCTION_ARGS)
{
    TriggerData *trigdata;

    if (!CALLED_AS_TRIGGER(fcinfo))
        elog(ERROR, "pgct_no_truncate must be called as a trigger");
    trigdata = (TriggerData *)fcinfo->context;
    if (!TRIGGER_FIRED_BY_TRUNCATE(trigdata->tg_event))
        elog(ERROR, "pgct_no_truncate must be a TRUNCATE trigger");

    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("cannot truncate tracked relation \"%s\"",
                    RelationGetRelationName(trigdata->tg_relation)),
             errdetail("TRUNCATE would remove tracked rows without recording "
                       "their deleted keys."),
             errhint("Disable change tracking before truncating the "
                     "relation.")));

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

Datum pgct_on_ddl_start(PG_FUNCTION_ARGS)
{
    EventTriggerData *ev;
    DropStmt *stmt;
    ListCell *lc;
    bool drops_extension = false;
    int rc;
    uint64 i;
    char **schemas;
    char **tables;
    int count;

    if (!CALLED_AS_EVENT_TRIGGER(fcinfo))
        elog(ERROR, "pgct_on_ddl_start must be called as an event trigger");

    if (pgct_internal_ddl_depth > 0)
        PG_RETURN_NULL();

    ev = (EventTriggerData *)fcinfo->context;
    if (!IsA(ev->parsetree, DropStmt))
        PG_RETURN_NULL();

    stmt = (DropStmt *)ev->parsetree;
    if (stmt->removeType != OBJECT_EXTENSION)
        PG_RETURN_NULL();

    foreach (lc, stmt->objects)
    {
        Node *object = (Node *)lfirst(lc);

        if (IsA(object, String))
        {
            String *value = (String *)object;

            if (strcmp(value->sval, "pg_change_tracking") == 0)
            {
                drops_extension = true;
                break;
            }
        }
        else if (IsA(object, List))
        {
            List *name = (List *)object;

            if (list_length(name) == 1)
            {
                String *value = linitial_node(String, name);

                if (strcmp(value->sval, "pg_change_tracking") == 0)
                {
                    drops_extension = true;
                    break;
                }
            }
        }
    }

    if (!drops_extension)
        PG_RETURN_NULL();

    pgct_internal_ddl_depth++;
    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "could not connect to SPI");

    rc = SPI_execute("SELECT schema_name::text, table_name::text "
                     "FROM _change_tracking.relations ORDER BY tracking_id",
                     false, 0);
    if (rc != SPI_OK_SELECT)
        elog(ERROR, "could not list tracked relations for drop extension");

    count = (int)SPI_processed;
    schemas = count > 0 ? palloc(sizeof(char *) * count) : NULL;
    tables = count > 0 ? palloc(sizeof(char *) * count) : NULL;
    for (i = 0; i < SPI_processed; i++)
    {
        char *schema =
            SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1);
        char *table =
            SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 2);

        if (schema == NULL || table == NULL)
            elog(ERROR, "tracked relation name is null");
        schemas[i] = pstrdup(schema);
        tables[i] = pstrdup(table);
    }

    for (i = 0; i < (uint64)count; i++)
    {
        char *qualified = quote_qualified_identifier(schemas[i], tables[i]);
        char *sql;

        sql = psprintf("DROP TRIGGER IF EXISTS _pgct_capture ON %s", qualified);
        rc = SPI_execute(sql, false, 0);
        if (rc != SPI_OK_UTILITY)
            elog(ERROR, "could not drop change tracking trigger");

        sql = psprintf("DROP TRIGGER IF EXISTS _pgct_no_truncate ON %s",
                       qualified);
        rc = SPI_execute(sql, false, 0);
        if (rc != SPI_OK_UTILITY)
            elog(ERROR, "could not drop truncate protection trigger");
    }

    pgct_internal_ddl_depth--;
    SPI_finish();
    PG_RETURN_NULL();
}

Datum pgct_enable(PG_FUNCTION_ARGS)
{
    if (PG_ARGISNULL(0))
        ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        errmsg("relation cannot be null")));

    pgct_enable_internal(PG_GETARG_OID(0), false);
    PG_RETURN_VOID();
}

Datum pgct_enable_logical(PG_FUNCTION_ARGS)
{
    if (PG_ARGISNULL(0))
        ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        errmsg("relation cannot be null")));

    pgct_enable_internal(PG_GETARG_OID(0), true);
    PG_RETURN_VOID();
}

static void pgct_enable_internal(Oid relid, bool logical)
{
    Relation rel;
    char *relname;
    char *nspname;
    char *qualified_rel;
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
    char *trigger_sql;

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
    qualified_rel = quote_qualified_identifier(nspname, relname);
    relation_close(rel, NoLock);

    pgct_internal_ddl_depth++;
    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "could not connect to SPI");

    argtypes[0] = OIDOID;
    values[0] = ObjectIdGetDatum(relid);
    rc = SPI_execute_with_args(
        "SELECT a.attnum, a.attname, a.atttypid, a.atttypmod, a.attcollation "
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
            ereport(ERROR,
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
    rc = SPI_execute_with_args(
        "SELECT tracking_id FROM _change_tracking.relations WHERE relid = $1",
        1, argtypes, values, NULL, true, 0);
    if (rc != SPI_OK_SELECT)
        elog(ERROR, "could not inspect tracked relations");
    if (SPI_processed > 0)
        ereport(ERROR,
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
            "(tracking_id, position, column_name, attnum, type_oid, type_mod, "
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
    appendStringInfo(&ddl,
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

    if (logical)
    {
        argtypes[0] = INT8OID;
        values[0] = Int64GetDatum(tracking_id);
        rc = SPI_execute_with_args(
            "INSERT INTO _change_tracking.logical_relations (tracking_id) "
            "VALUES ($1)",
            1, argtypes, values, NULL, false, 0);
        if (rc != SPI_OK_INSERT)
            elog(ERROR, "could not register logical tracked relation");

        {
            Oid ins_types[2] = {INT8OID, OIDOID};
            Datum ins_values[2];

            ins_values[0] = Int64GetDatum(tracking_id);
            ins_values[1] = ObjectIdGetDatum(relid);
            rc = SPI_execute_with_args(
                "INSERT INTO _change_tracking.logical_columns "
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
                elog(ERROR, "could not register logical relation columns");
        }
    }
    else
    {
        trigger_sql =
            psprintf("CREATE TRIGGER _pgct_capture AFTER INSERT OR UPDATE OR "
                     "DELETE ON %s "
                     "FOR EACH ROW EXECUTE FUNCTION _change_tracking.capture()",
                     qualified_rel);
        rc = SPI_execute(trigger_sql, false, 0);
        if (rc != SPI_OK_UTILITY)
            elog(ERROR, "could not create change tracking trigger");

        trigger_sql =
            psprintf("CREATE TRIGGER _pgct_no_truncate BEFORE TRUNCATE ON %s "
                     "FOR EACH STATEMENT EXECUTE FUNCTION "
                     "_change_tracking.no_truncate()",
                     qualified_rel);
        rc = SPI_execute(trigger_sql, false, 0);
        if (rc != SPI_OK_UTILITY)
            elog(ERROR, "could not create truncate protection trigger");
    }

    pgct_internal_ddl_depth--;
    SPI_finish();
}

Datum pgct_disable(PG_FUNCTION_ARGS)
{
    Oid relid;
    Relation rel;
    char *relname;
    char *nspname;
    char *qualified_rel;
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
    nspname = pstrdup(get_namespace_name(RelationGetNamespace(rel)));
    qualified_rel = quote_qualified_identifier(nspname, relname);
    relation_close(rel, NoLock);

    pgct_internal_ddl_depth++;
    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "could not connect to SPI");

    rc = SPI_execute(
        "SELECT last_version FROM _change_tracking.state FOR UPDATE", false, 1);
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

        tracking_id = DatumGetInt64(SPI_getbinval(tuple, tupdesc, 1, &isnull));
        value = SPI_getvalue(tuple, tupdesc, 2);
        if (value == NULL)
            elog(ERROR, "auxiliary table name is null");
        aux_table = pstrdup(value);
        value = SPI_getvalue(tuple, tupdesc, 3);
        if (value == NULL)
            elog(ERROR, "tracking function name is null");
        change_function = pstrdup(value);
    }

    sql = psprintf("DROP TRIGGER IF EXISTS _pgct_capture ON %s", qualified_rel);
    rc = SPI_execute(sql, false, 0);
    if (rc != SPI_OK_UTILITY)
        elog(ERROR, "could not drop change tracking trigger");

    sql = psprintf("DROP TRIGGER IF EXISTS _pgct_no_truncate ON %s",
                   qualified_rel);
    rc = SPI_execute(sql, false, 0);
    if (rc != SPI_OK_UTILITY)
        elog(ERROR, "could not drop truncate protection trigger");

    pgct_drop_tracking_objects(change_function);

    sql = psprintf("ALTER EXTENSION pg_change_tracking DROP TABLE "
                   "_change_tracking.%s",
                   quote_identifier(aux_table));
    rc = SPI_execute(sql, false, 0);
    if (rc != SPI_OK_UTILITY)
        elog(ERROR, "could not remove auxiliary table from extension");

    sql =
        psprintf("DROP TABLE _change_tracking.%s", quote_identifier(aux_table));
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

    pgct_internal_ddl_depth--;
    SPI_finish();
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
