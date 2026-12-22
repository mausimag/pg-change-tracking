/*
 * Experimental logical-decoding consumer for pg-change-tracking.
 *
 * This is a prototype, not part of the extension installation. It uses the
 * built-in pgoutput plugin and libpq only.
 */
#define _POSIX_C_SOURCE 200809L

#include <libpq-fe.h>

#include <ctype.h>
#include <errno.h>
#include <inttypes.h>
#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define OID_INT8 20
#define OID_TEXT 25
#define OID_OID 26
#define OID_BPCHAR 1042
#define OID_INT8_ARRAY 1016
#define OID_BPCHAR_ARRAY 1014
#define EPOCH_2000_USEC INT64_C(946684800000000)
#define DELIMITER_CHAR '\037'
#define BATCH_MAX_TX 20000
#define BATCH_IDLE_MS 5
#define BATCH_LARGE_EVENTS 1000
#define EVENT_CHUNK_MAX 2000

typedef struct Options
{
    const char *mode;
    const char *conninfo;
    const char *slot;
    const char *publication;
    const char *load_sql_path;
} Options;

typedef struct Reader
{
    const uint8_t *data;
    size_t len;
    size_t pos;
} Reader;

typedef struct ColumnDef
{
    int attnum;
    char *name;
    uint32_t type_oid;
    int32_t type_mod;
    uint32_t collation_oid;
    bool is_key;
} ColumnDef;

typedef struct KeyDef
{
    int position;
    int attnum;
    char *name;
    uint32_t type_oid;
    int32_t type_mod;
    uint32_t collation_oid;
    char *type_name;
    char *collation_sql;
    uint32_t array_type_oid;
    char *array_type_name;
} KeyDef;

typedef struct RelationDef
{
    int64_t tracking_id;
    uint32_t relid;
    char *schema_name;
    char *table_name;
    char *aux_table;
    char *order_column;
    char *change_function;
    int nkeys;
    KeyDef *keys;
    int ncols;
    ColumnDef *cols;
    bool map_valid;
    int *key_col_index;
    char *compare_sql;
    char *array_insert_sql;
} RelationDef;

typedef struct SlotInfo
{
    bool exists;
    char *database;
    char *plugin;
    char *slot_type;
    bool active;
    char *restart_lsn;
    char *confirmed_flush_lsn;
    char *wal_status;
    char *invalidation_reason;
} SlotInfo;

typedef struct DurableState
{
    char *generation;
    int64_t system_identifier;
    uint32_t database_oid;
    char *database_name;
    char *slot_name;
    char *publication_name;
    char *plugin;
    uint64_t consistent_point;
    int64_t initial_version;
    int64_t last_applied_version;
    uint64_t last_applied_commit_lsn;
    uint64_t last_applied_end_lsn;
    int64_t applied_transactions;
    int64_t applied_events;
    char *status;
    char *invalid_reason;
} DurableState;

typedef struct TupleVal
{
    char kind;
    const uint8_t *data;
    uint32_t len;
} TupleVal;

typedef struct PendingEvent
{
    RelationDef *rel;
    int64_t version;
    int64_t order;
    char operation;
    char version_str[24];
    char order_str[24];
    char op_str[2];
    char **keys;
} PendingEvent;

typedef enum CmdType
{
    CMD_BEGIN,
    CMD_EVENT,
    CMD_UPDATE,
    CMD_COMMIT
} CmdType;

typedef struct Cmd
{
    CmdType type;
    uint64_t lsn;
    uint64_t end_lsn;
    RelationDef *rel;
    char operation;
    char **keys;
    char **old_keys;
} Cmd;

typedef struct Shared
{
    pthread_mutex_t mu;
    pthread_cond_t not_empty;
    pthread_cond_t not_full;
    Cmd *queue;
    int cap;
    int head;
    int count;
    bool stop;
    bool error;
    bool mark_invalid;
    char error_msg[1024];
    uint64_t durable_commit_lsn;
    uint64_t durable_end_lsn;
    int64_t durable_version;
    int wake_read;
    int wake_write;
} Shared;

typedef struct StreamCtx
{
    const Options *opts;
    PGconn *sql;
    RelationDef *rels;
    int nrels;
    Shared *shared;
    DurableState durable;
    bool in_tx;
    bool sql_tx_open;
    uint64_t tx_final_lsn;
    uint64_t tx_version;
    int64_t tx_order;
    int64_t tx_events;
    int64_t batch_tx_count;
    int64_t batch_events;
    int64_t batch_start_mono_ms;
    int64_t batch_last_activity_mono_ms;
    int64_t pending_version;
    uint64_t pending_commit_lsn;
    uint64_t pending_end_lsn;
    PendingEvent *pending_events;
    int pending_event_count;
    int pending_event_cap;
} StreamCtx;

typedef struct ReaderCtx
{
    PGconn *repl;
    RelationDef *rels;
    int nrels;
    Shared *shared;
    bool in_tx;
    bool skip_tx;
    uint64_t tx_final_lsn;
    int64_t last_feedback_mono_ms;
} ReaderCtx;

static char g_err[1024];
static volatile sig_atomic_t g_signal_stop = 0;
static bool g_debug = false;
static int64_t g_dbg_msg_ns = 0;
static int64_t g_dbg_flush_ns = 0;
static int64_t g_dbg_events_fn_ns = 0;
static int64_t g_dbg_insert_ns = 0;
static int64_t g_dbg_msgs = 0;
static int64_t g_dbg_types[256];

static void set_error(const char *fmt, ...)
{
    va_list ap;

    va_start(ap, fmt);
    vsnprintf(g_err, sizeof(g_err), fmt, ap);
    va_end(ap);
}

static void *xmalloc(size_t size)
{
    void *ptr = malloc(size == 0 ? 1 : size);

    if (ptr == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: out of memory\n");
        exit(1);
    }
    return ptr;
}

static char *xstrdup(const char *value)
{
    size_t len = strlen(value);
    char *copy = xmalloc(len + 1);

    memcpy(copy, value, len + 1);
    return copy;
}

static void signal_handler(int signo)
{
    (void)signo;
    g_signal_stop = 1;
}

static int64_t now_mono_ns(void)
{
    struct timespec ts;

    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0)
        return 0;
    return (int64_t)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}

static int64_t now_mono_ms(void)
{
    struct timespec ts;

    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0)
        return 0;
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static int64_t client_time_usec(void)
{
    struct timespec ts;

    if (clock_gettime(CLOCK_REALTIME, &ts) != 0)
        return 0;
    return (int64_t)ts.tv_sec * 1000000 + ts.tv_nsec / 1000 -
           EPOCH_2000_USEC;
}

static uint64_t parse_lsn(const char *text)
{
    unsigned int hi = 0;
    unsigned int lo = 0;

    if (sscanf(text, "%x/%x", &hi, &lo) != 2)
    {
        set_error("invalid LSN \"%s\"", text);
        return UINT64_MAX;
    }
    return ((uint64_t)hi << 32) | (uint64_t)lo;
}

static void format_lsn(uint64_t lsn, char *buffer, size_t size)
{
    snprintf(buffer, size, "%X/%X", (unsigned int)(lsn >> 32),
             (unsigned int)(lsn & UINT32_MAX));
}

static int64_t parse_i64_text(const char *text, const char *what)
{
    char *end = NULL;
    long long value;

    errno = 0;
    value = strtoll(text, &end, 10);
    if (errno != 0 || end == text || *end != '\0')
    {
        set_error("invalid %s value \"%s\"", what, text);
        return INT64_MIN;
    }
    return (int64_t)value;
}

static uint32_t parse_u32_text(const char *text, const char *what)
{
    char *end = NULL;
    unsigned long value;

    errno = 0;
    value = strtoul(text, &end, 10);
    if (errno != 0 || end == text || *end != '\0' || value > UINT32_MAX)
    {
        set_error("invalid %s value \"%s\"", what, text);
        return UINT32_MAX;
    }
    return (uint32_t)value;
}

static bool valid_identifier(const char *value)
{
    const unsigned char *p = (const unsigned char *)value;

    if (value == NULL || *value == '\0' || strlen(value) > 63)
        return false;
    for (; *p != '\0'; p++)
    {
        if (!(isalnum(*p) || *p == '_'))
            return false;
    }
    return true;
}

static bool read_u8(Reader *r, uint8_t *out)
{
    if (r->pos + 1 > r->len)
    {
        set_error("truncated message while reading byte");
        return false;
    }
    *out = r->data[r->pos++];
    return true;
}

static bool read_u16(Reader *r, uint16_t *out)
{
    if (r->pos + 2 > r->len)
    {
        set_error("truncated message while reading int16");
        return false;
    }
    *out = ((uint16_t)r->data[r->pos] << 8) | (uint16_t)r->data[r->pos + 1];
    r->pos += 2;
    return true;
}

static bool read_u32(Reader *r, uint32_t *out)
{
    if (r->pos + 4 > r->len)
    {
        set_error("truncated message while reading int32");
        return false;
    }
    *out = ((uint32_t)r->data[r->pos] << 24) |
           ((uint32_t)r->data[r->pos + 1] << 16) |
           ((uint32_t)r->data[r->pos + 2] << 8) |
           (uint32_t)r->data[r->pos + 3];
    r->pos += 4;
    return true;
}

static bool read_u64(Reader *r, uint64_t *out)
{
    uint32_t hi;
    uint32_t lo;

    if (!read_u32(r, &hi) || !read_u32(r, &lo))
        return false;
    *out = ((uint64_t)hi << 32) | (uint64_t)lo;
    return true;
}

static bool read_i32(Reader *r, int32_t *out)
{
    uint32_t value;

    if (!read_u32(r, &value))
        return false;
    *out = (int32_t)value;
    return true;
}

static bool read_cstr(Reader *r, const char **out)
{
    size_t start = r->pos;
    const uint8_t *nul;

    if (r->pos >= r->len)
    {
        set_error("truncated message while reading string");
        return false;
    }
    nul = memchr(r->data + r->pos, 0, r->len - r->pos);
    if (nul == NULL)
    {
        set_error("unterminated string in message");
        return false;
    }
    *out = (const char *)(r->data + r->pos);
    r->pos = (size_t)(nul - r->data) + 1;
    (void)start;
    return true;
}

static bool read_bytes(Reader *r, uint32_t len, const uint8_t **out)
{
    if ((size_t)len > r->len - r->pos)
    {
        set_error("truncated message while reading %u bytes", len);
        return false;
    }
    *out = r->data + r->pos;
    r->pos += len;
    return true;
}

static bool ensure_message_consumed(Reader *r, const char *what)
{
    if (r->pos != r->len)
    {
        set_error("%s message has %zu trailing bytes", what,
                  r->len - r->pos);
        return false;
    }
    return true;
}

static bool parse_conninfo_keywords(const char *conninfo, bool replication,
                                    char ***out_keys, char ***out_values)
{
    PQconninfoOption *opts;
    char *parse_err = NULL;
    int count = 0;
    int i;
    int j = 0;
    char **keys;
    char **values;

    opts = PQconninfoParse(conninfo, &parse_err);
    if (opts == NULL)
    {
        set_error("invalid connection string: %s",
                  parse_err != NULL ? parse_err : "unknown error");
        if (parse_err != NULL)
            PQfreemem(parse_err);
        return false;
    }
    if (parse_err != NULL)
    {
        PQfreemem(parse_err);
        parse_err = NULL;
    }

    for (i = 0; opts[i].keyword != NULL; i++)
    {
        if (opts[i].val != NULL)
            count++;
    }
    keys = xmalloc((size_t)(count + 4) * sizeof(char *));
    values = xmalloc((size_t)(count + 4) * sizeof(char *));
    for (i = 0; opts[i].keyword != NULL; i++)
    {
        if (opts[i].val == NULL)
            continue;
        if (strcmp(opts[i].keyword, "replication") == 0 ||
            strcmp(opts[i].keyword, "application_name") == 0)
            continue;
        keys[j] = xstrdup(opts[i].keyword);
        values[j] = xstrdup(opts[i].val);
        j++;
    }
    keys[j] = xstrdup("application_name");
    values[j] = xstrdup("pgct_logical_consumer");
    j++;
    if (replication)
    {
        keys[j] = xstrdup("replication");
        values[j] = xstrdup("database");
        j++;
    }
    keys[j] = NULL;
    values[j] = NULL;
    PQconninfoFree(opts);

    *out_keys = keys;
    *out_values = values;
    return true;
}

static PGconn *connect_database(const char *conninfo, bool replication,
                                char *errbuf, size_t errsize)
{
    char **keys = NULL;
    char **values = NULL;
    PGconn *conn;

    if (!parse_conninfo_keywords(conninfo, replication, &keys, &values))
    {
        snprintf(errbuf, errsize, "%s", g_err);
        return NULL;
    }
    conn = PQconnectdbParams((const char *const *)keys,
                             (const char *const *)values, 0);
    {
        int i;

        for (i = 0; keys[i] != NULL; i++)
        {
            free(keys[i]);
            free(values[i]);
        }
        free(keys);
        free(values);
    }
    if (PQstatus(conn) != CONNECTION_OK)
    {
        snprintf(errbuf, errsize, "%s", PQerrorMessage(conn));
        PQfinish(conn);
        return NULL;
    }
    return conn;
}

static void copy_pg_result_error(PGresult *res, PGconn *conn, char *errbuf,
                                 size_t errsize)
{
    const char *msg = NULL;

    if (res != NULL)
        msg = PQresultErrorMessage(res);
    if (msg == NULL || *msg == '\0')
        msg = PQerrorMessage(conn);
    snprintf(errbuf, errsize, "%s", msg != NULL ? msg : "unknown SQL error");
}

static PGresult *sql_exec(PGconn *conn, const char *sql, char *errbuf,
                          size_t errsize)
{
    PGresult *res = PQexec(conn, sql);
    ExecStatusType status = PQresultStatus(res);

    if (status != PGRES_COMMAND_OK && status != PGRES_TUPLES_OK)
    {
        copy_pg_result_error(res, conn, errbuf, errsize);
        PQclear(res);
        return NULL;
    }
    return res;
}

static PGresult *sql_exec_params(PGconn *conn, const char *sql, int nparams,
                                 const Oid *param_types,
                                 const char *const *param_values,
                                 char *errbuf, size_t errsize)
{
    PGresult *res =
        PQexecParams(conn, sql, nparams, param_types, param_values, NULL, NULL,
                     0);
    ExecStatusType status = PQresultStatus(res);

    if (status != PGRES_COMMAND_OK && status != PGRES_TUPLES_OK)
    {
        copy_pg_result_error(res, conn, errbuf, errsize);
        PQclear(res);
        return NULL;
    }
    return res;
}

static char *result_get_copy(PGresult *res, int row, int col)
{
    if (PQgetisnull(res, row, col))
        return NULL;
    return xstrdup(PQgetvalue(res, row, col));
}

static char *sql_quote_ident(PGconn *conn, const char *ident)
{
    char *quoted = PQescapeIdentifier(conn, ident, strlen(ident));

    if (quoted == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: could not quote identifier\n");
        exit(1);
    }
    return quoted;
}

static char *build_compare_sql(PGconn *conn, RelationDef *rel)
{
    size_t cap = 64;
    char *sql;
    size_t used;
    int i;

    (void)conn;
    for (i = 0; i < rel->nkeys; i++)
    {
        cap += 64;
        if (rel->keys[i].collation_sql != NULL)
            cap += strlen(rel->keys[i].collation_sql) * 2;
    }
    sql = xmalloc(cap);
    used = (size_t)snprintf(sql, cap, "SELECT ");
    for (i = 0; i < rel->nkeys; i++)
    {
        int left = i * 2 + 1;
        int right = left + 1;

        if (i > 0)
            used += (size_t)snprintf(sql + used, cap - used, " AND ");
        if (rel->keys[i].collation_sql != NULL)
            used += (size_t)snprintf(sql + used, cap - used,
                                     "$%d COLLATE %s = $%d COLLATE %s", left,
                                     rel->keys[i].collation_sql, right,
                                     rel->keys[i].collation_sql);
        else
            used += (size_t)snprintf(sql + used, cap - used,
                                     "$%d = $%d", left, right);
    }
    return sql;
}

static char *build_array_insert_sql(PGconn *conn, RelationDef *rel)
{
    char *aux = sql_quote_ident(conn, rel->aux_table);
    char *order = sql_quote_ident(conn, rel->order_column);
    size_t cap = 256 + strlen(aux) + strlen(order);
    char *sql;
    size_t used;
    int i;
    int p = 1;

    for (i = 0; i < rel->nkeys; i++)
        cap += strlen(rel->keys[i].name) * 2 +
               strlen(rel->keys[i].array_type_name) + 64;
    sql = xmalloc(cap);
    used = (size_t)snprintf(sql, cap, "INSERT INTO _change_tracking.%s (",
                            aux);
    for (i = 0; i < rel->nkeys; i++)
    {
        char *col = sql_quote_ident(conn, rel->keys[i].name);

        used += (size_t)snprintf(sql + used, cap - used, "%s%s",
                                 i > 0 ? ", " : "", col);
        PQfreemem(col);
    }
    used += (size_t)snprintf(sql + used, cap - used,
                             ", change_version, change_operation, %s) "
                             "SELECT * FROM ROWS FROM (",
                             order);
    for (i = 0; i < rel->nkeys; i++)
    {
        used += (size_t)snprintf(sql + used, cap - used,
                                 "%spg_catalog.unnest($%d::%s)",
                                 i > 0 ? ", " : "", p++,
                                 rel->keys[i].array_type_name);
    }
    {
        int p_version = p++;
        int p_op = p++;
        int p_order = p++;

        used += (size_t)snprintf(sql + used, cap - used,
                                 ", pg_catalog.unnest($%d::bigint[])"
                                 ", pg_catalog.unnest($%d::bpchar[])"
                                 ", pg_catalog.unnest($%d::bigint[]))",
                                 p_version, p_op, p_order);
    }
    PQfreemem(aux);
    PQfreemem(order);
    return sql;
}

static void free_relation_def(RelationDef *rel)
{
    int i;

    free(rel->schema_name);
    free(rel->table_name);
    free(rel->aux_table);
    free(rel->order_column);
    free(rel->change_function);
    free(rel->key_col_index);
    free(rel->compare_sql);
    free(rel->array_insert_sql);
    for (i = 0; i < rel->nkeys; i++)
    {
        free(rel->keys[i].name);
        free(rel->keys[i].type_name);
        free(rel->keys[i].collation_sql);
        free(rel->keys[i].array_type_name);
    }
    free(rel->keys);
    for (i = 0; i < rel->ncols; i++)
        free(rel->cols[i].name);
    free(rel->cols);
}

static void free_relations(RelationDef *rels, int nrels)
{
    int i;

    for (i = 0; i < nrels; i++)
        free_relation_def(&rels[i]);
    free(rels);
}

static RelationDef *find_relation(RelationDef *rels, int nrels, uint32_t relid)
{
    int i;

    for (i = 0; i < nrels; i++)
    {
        if (rels[i].relid == relid)
            return &rels[i];
    }
    return NULL;
}

static RelationDef *load_relations(PGconn *sql, int *out_nrels, char *errbuf,
                                   size_t errsize)
{
    PGresult *res;
    int nrels;
    int i;
    RelationDef *rels;

    res = sql_exec(sql,
                   "SELECT r.tracking_id::text, r.relid::text, "
                   "r.schema_name::text, r.table_name::text, "
                   "r.aux_table::text, r.order_column::text, "
                   "r.change_function::text "
                   "FROM _change_tracking.relations r "
                   "JOIN _change_tracking.logical_relations lr "
                   "ON lr.tracking_id = r.tracking_id "
                   "ORDER BY r.tracking_id",
                   errbuf, errsize);
    if (res == NULL)
        return NULL;
    if (PQntuples(res) == 0)
    {
        snprintf(errbuf, errsize,
                 "no relations registered with change_tracking.enable_logical");
        PQclear(res);
        return NULL;
    }
    nrels = PQntuples(res);
    rels = xmalloc((size_t)nrels * sizeof(RelationDef));
    memset(rels, 0, (size_t)nrels * sizeof(RelationDef));
    for (i = 0; i < nrels; i++)
    {
        RelationDef *rel = &rels[i];
        int64_t tracking_id = parse_i64_text(PQgetvalue(res, i, 0), "tracking_id");
        uint32_t relid = parse_u32_text(PQgetvalue(res, i, 1), "relation oid");
        char idbuf[32];
        Oid param_types[1] = {OID_INT8};
        const char *param_values[1];
        PGresult *sub;
        int j;

        if (tracking_id == INT64_MIN || relid == UINT32_MAX)
        {
            snprintf(errbuf, errsize, "%s", g_err);
            for (j = 0; j <= i; j++)
                free_relation_def(&rels[j]);
            free(rels);
            PQclear(res);
            return NULL;
        }
        rel->tracking_id = tracking_id;
        rel->relid = relid;
        rel->schema_name = result_get_copy(res, i, 2);
        rel->table_name = result_get_copy(res, i, 3);
        rel->aux_table = result_get_copy(res, i, 4);
        rel->order_column = result_get_copy(res, i, 5);
        rel->change_function = result_get_copy(res, i, 6);

        snprintf(idbuf, sizeof(idbuf), "%" PRId64, tracking_id);
        param_values[0] = idbuf;
        sub = sql_exec_params(
            sql,
            "SELECT kc.position::text, kc.attnum::text, kc.column_name::text, "
            "kc.type_oid::text, kc.type_mod::text, kc.collation_oid::text, "
            "pg_catalog.format_type(kc.type_oid, kc.type_mod), "
            "CASE WHEN kc.collation_oid <> 0 THEN "
            "(SELECT pg_catalog.quote_ident(cn.nspname) || '.' || "
            "pg_catalog.quote_ident(co.collname) "
            "FROM pg_catalog.pg_collation co "
            "JOIN pg_catalog.pg_namespace cn ON cn.oid = co.collnamespace "
            "WHERE co.oid = kc.collation_oid) ELSE NULL END, "
            "t.typarray::text, pg_catalog.format_type(t.typarray, -1) "
            "FROM _change_tracking.key_columns kc "
            "JOIN pg_catalog.pg_type t ON t.oid = kc.type_oid "
            "WHERE kc.tracking_id = $1 ORDER BY kc.position",
            1, param_types, param_values, errbuf, errsize);
        if (sub == NULL)
        {
            for (j = 0; j <= i; j++)
                free_relation_def(&rels[j]);
            free(rels);
            PQclear(res);
            return NULL;
        }
        rel->nkeys = PQntuples(sub);
        rel->keys = xmalloc((size_t)rel->nkeys * sizeof(KeyDef));
        memset(rel->keys, 0, (size_t)rel->nkeys * sizeof(KeyDef));
        for (j = 0; j < rel->nkeys; j++)
        {
            KeyDef *key = &rel->keys[j];

            key->position = (int)parse_i64_text(PQgetvalue(sub, j, 0), "key position");
            key->attnum = (int)parse_i64_text(PQgetvalue(sub, j, 1), "key attnum");
            key->name = result_get_copy(sub, j, 2);
            key->type_oid = parse_u32_text(PQgetvalue(sub, j, 3), "key type oid");
            key->type_mod = (int32_t)parse_i64_text(PQgetvalue(sub, j, 4), "key typmod");
            key->collation_oid = parse_u32_text(PQgetvalue(sub, j, 5), "key collation oid");
            key->type_name = result_get_copy(sub, j, 6);
            key->collation_sql = result_get_copy(sub, j, 7);
            key->array_type_oid = parse_u32_text(PQgetvalue(sub, j, 8), "key array type oid");
            key->array_type_name = result_get_copy(sub, j, 9);
        }
        PQclear(sub);

        sub = sql_exec_params(
            sql,
            "SELECT lc.attnum::text, lc.column_name::text, lc.type_oid::text, "
            "lc.type_mod::text, lc.collation_oid::text, lc.is_key "
            "FROM _change_tracking.logical_columns lc "
            "WHERE lc.tracking_id = $1 ORDER BY lc.position",
            1, param_types, param_values, errbuf, errsize);
        if (sub == NULL)
        {
            for (j = 0; j <= i; j++)
                free_relation_def(&rels[j]);
            free(rels);
            PQclear(res);
            return NULL;
        }
        rel->ncols = PQntuples(sub);
        rel->cols = xmalloc((size_t)rel->ncols * sizeof(ColumnDef));
        memset(rel->cols, 0, (size_t)rel->ncols * sizeof(ColumnDef));
        for (j = 0; j < rel->ncols; j++)
        {
            ColumnDef *col = &rel->cols[j];

            col->attnum = (int)parse_i64_text(PQgetvalue(sub, j, 0), "column attnum");
            col->name = result_get_copy(sub, j, 1);
            col->type_oid = parse_u32_text(PQgetvalue(sub, j, 2), "column type oid");
            col->type_mod = (int32_t)parse_i64_text(PQgetvalue(sub, j, 3), "column typmod");
            col->collation_oid = parse_u32_text(PQgetvalue(sub, j, 4), "column collation oid");
            col->is_key = (PQgetvalue(sub, j, 5)[0] == 't');
        }
        PQclear(sub);

        rel->key_col_index = xmalloc((size_t)rel->nkeys * sizeof(int));
        for (j = 0; j < rel->nkeys; j++)
            rel->key_col_index[j] = -1;
        rel->compare_sql = build_compare_sql(sql, rel);
        rel->array_insert_sql = build_array_insert_sql(sql, rel);
    }
    PQclear(res);
    *out_nrels = nrels;
    return rels;
}

static SlotInfo *get_slot_info(PGconn *sql, const char *slot_name, char *errbuf,
                               size_t errsize)
{
    Oid param_types[1] = {OID_TEXT};
    const char *param_values[1] = {slot_name};
    PGresult *res;
    SlotInfo *info;

    res = sql_exec_params(sql,
                          "SELECT slot_name::text, plugin::text, slot_type::text, "
                          "database::text, active, restart_lsn::text, "
                          "confirmed_flush_lsn::text, wal_status::text, "
                          "invalidation_reason::text "
                          "FROM pg_replication_slots WHERE slot_name = $1",
                          1, param_types, param_values, errbuf, errsize);
    if (res == NULL)
        return NULL;
    info = xmalloc(sizeof(SlotInfo));
    memset(info, 0, sizeof(SlotInfo));
    if (PQntuples(res) > 0)
    {
        info->exists = true;
        info->database = result_get_copy(res, 0, 3);
        info->plugin = result_get_copy(res, 0, 1);
        info->slot_type = result_get_copy(res, 0, 2);
        info->active = (strcmp(PQgetvalue(res, 0, 4), "t") == 0);
        info->restart_lsn = result_get_copy(res, 0, 5);
        info->confirmed_flush_lsn = result_get_copy(res, 0, 6);
        info->wal_status = result_get_copy(res, 0, 7);
        info->invalidation_reason = result_get_copy(res, 0, 8);
    }
    PQclear(res);
    return info;
}

static void free_slot_info(SlotInfo *info)
{
    if (info == NULL)
        return;
    free(info->database);
    free(info->plugin);
    free(info->slot_type);
    free(info->restart_lsn);
    free(info->confirmed_flush_lsn);
    free(info->wal_status);
    free(info->invalidation_reason);
    free(info);
}

static bool validate_publication_and_catalog(PGconn *sql,
                                             const char *publication,
                                             RelationDef *rels, int nrels,
                                             char *errbuf, size_t errsize)
{
    Oid text_type[1] = {OID_TEXT};
    const char *pub_param[1] = {publication};
    PGresult *res;
    bool *seen;
    int i;
    int j;

    res = sql_exec_params(
        sql,
        "SELECT pubname::text, puballtables, pubinsert, "
        "pubupdate, pubdelete, pubtruncate "
        "FROM pg_publication WHERE pubname = $1",
        1, text_type, pub_param, errbuf, errsize);
    if (res == NULL)
        return false;
    if (PQntuples(res) != 1)
    {
        snprintf(errbuf, errsize, "publication \"%s\" does not exist", publication);
        PQclear(res);
        return false;
    }
    if (strcmp(PQgetvalue(res, 0, 1), "f") != 0)
    {
        snprintf(errbuf, errsize,
                 "publication \"%s\" must be explicit, not FOR ALL TABLES",
                 publication);
        PQclear(res);
        return false;
    }
    if (strcmp(PQgetvalue(res, 0, 2), "t") != 0 ||
        strcmp(PQgetvalue(res, 0, 3), "t") != 0 ||
        strcmp(PQgetvalue(res, 0, 4), "t") != 0 ||
        strcmp(PQgetvalue(res, 0, 5), "t") != 0)
    {
        snprintf(errbuf, errsize,
                 "publication \"%s\" must publish insert, update, delete and "
                 "truncate",
                 publication);
        PQclear(res);
        return false;
    }
    PQclear(res);

    seen = xmalloc((size_t)nrels * sizeof(bool));
    memset(seen, 0, (size_t)nrels * sizeof(bool));
    res = sql_exec_params(sql,
                          "SELECT schemaname::text, tablename::text, rowfilter "
                          "FROM pg_publication_tables WHERE pubname = $1 "
                          "ORDER BY schemaname, tablename",
                          1, text_type, pub_param, errbuf, errsize);
    if (res == NULL)
    {
        free(seen);
        return false;
    }
    for (i = 0; i < PQntuples(res); i++)
    {
        const char *schema = PQgetvalue(res, i, 0);
        const char *table = PQgetvalue(res, i, 1);
        bool found = false;

        if (!PQgetisnull(res, i, 2))
        {
            snprintf(errbuf, errsize, "row filter on %s.%s is not supported",
                     schema, table);
            PQclear(res);
            free(seen);
            return false;
        }

        for (j = 0; j < nrels; j++)
        {
            if (strcmp(rels[j].schema_name, schema) == 0 &&
                strcmp(rels[j].table_name, table) == 0)
            {
                if (seen[j])
                {
                    snprintf(errbuf, errsize,
                             "duplicate publication table entry for %s.%s",
                             schema, table);
                    PQclear(res);
                    free(seen);
                    return false;
                }
                seen[j] = true;
                found = true;
                break;
            }
        }
        if (!found)
        {
            snprintf(errbuf, errsize,
                     "publication \"%s\" contains unregistered table %s.%s",
                     publication, schema, table);
            PQclear(res);
            free(seen);
            return false;
        }
    }
    PQclear(res);
    for (i = 0; i < nrels; i++)
    {
        if (!seen[i])
        {
            snprintf(errbuf, errsize,
                     "registered relation %s.%s is not in publication \"%s\"",
                     rels[i].schema_name, rels[i].table_name, publication);
            free(seen);
            return false;
        }
    }
    free(seen);

    for (i = 0; i < nrels; i++)
    {
        RelationDef *rel = &rels[i];
        char relidbuf[32];
        Oid params[3] = {OID_TEXT, OID_TEXT, OID_TEXT};
        const char *values[3];

        /* Validate live relation identity and replica identity default. */
        snprintf(relidbuf, sizeof(relidbuf), "%u", rel->relid);
        values[0] = relidbuf;
        res = sql_exec_params(
            sql,
            "SELECT c.relkind::text, c.relpersistence::text, "
            "c.relreplident::text, c.relrowsecurity, "
            "n.nspname::text, c.relname::text "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE c.oid = $1::oid",
            1, (const Oid[]){OID_TEXT}, (const char *const[]){relidbuf}, errbuf,
            errsize);
        if (res == NULL)
            return false;
        if (PQntuples(res) != 1)
        {
            snprintf(errbuf, errsize, "relation \"%s.%s\" does not exist",
                     rel->schema_name, rel->table_name);
            PQclear(res);
            return false;
        }
        if (strcmp(PQgetvalue(res, 0, 0), "r") != 0 ||
            strcmp(PQgetvalue(res, 0, 1), "p") != 0 ||
            strcmp(PQgetvalue(res, 0, 3), "f") != 0 ||
            strcmp(PQgetvalue(res, 0, 4), rel->schema_name) != 0 ||
            strcmp(PQgetvalue(res, 0, 5), rel->table_name) != 0)
        {
            snprintf(errbuf, errsize,
                     "relation %s.%s is no longer a plain permanent table",
                     rel->schema_name, rel->table_name);
            PQclear(res);
            return false;
        }
        if (strcmp(PQgetvalue(res, 0, 2), "d") != 0)
        {
            snprintf(errbuf, errsize,
                     "relation %s.%s must use REPLICA IDENTITY DEFAULT",
                     rel->schema_name, rel->table_name);
            PQclear(res);
            return false;
        }
        PQclear(res);

        /* Validate live published columns against the registered baseline. */
        res = sql_exec_params(
            sql,
            "SELECT a.attnum::text, a.attname::text, a.atttypid::text, "
            "a.atttypmod::text, a.attcollation::text "
            "FROM pg_catalog.pg_attribute a "
            "WHERE a.attrelid = $1::oid AND a.attnum > 0 AND NOT a.attisdropped "
            "AND a.attgenerated = '' ORDER BY a.attnum",
            1, (const Oid[]){OID_TEXT}, (const char *const[]){relidbuf}, errbuf,
            errsize);
        if (res == NULL)
            return false;
        if (PQntuples(res) != rel->ncols)
        {
            snprintf(errbuf, errsize,
                     "relation %s.%s columns changed; full reload required",
                     rel->schema_name, rel->table_name);
            PQclear(res);
            return false;
        }
        for (j = 0; j < rel->ncols; j++)
        {
            ColumnDef *col = &rel->cols[j];
            int attnum = (int)parse_i64_text(PQgetvalue(res, j, 0), "attnum");
            uint32_t type_oid = parse_u32_text(PQgetvalue(res, j, 2), "type oid");
            int32_t type_mod = (int32_t)parse_i64_text(PQgetvalue(res, j, 3), "typmod");
            uint32_t coll = parse_u32_text(PQgetvalue(res, j, 4), "collation oid");

            if (attnum != col->attnum || strcmp(PQgetvalue(res, j, 1), col->name) != 0 ||
                type_oid != col->type_oid || type_mod != col->type_mod ||
                coll != col->collation_oid)
            {
                snprintf(errbuf, errsize,
                         "relation %s.%s columns changed at column %d; full "
                         "reload required",
                         rel->schema_name, rel->table_name, j + 1);
                PQclear(res);
                return false;
            }
        }
        PQclear(res);

        /* Validate primary key order and identity from the catalog. */
        res = sql_exec_params(
            sql,
            "SELECT a.attname::text "
            "FROM pg_catalog.pg_index i "
            "CROSS JOIN LATERAL unnest(i.indkey::smallint[]) "
            "WITH ORDINALITY AS k(attnum, ord) "
            "JOIN pg_catalog.pg_attribute a "
            "ON a.attrelid = i.indrelid AND a.attnum = k.attnum "
            "WHERE i.indrelid = $1::oid AND i.indisprimary AND i.indisvalid "
            "AND k.ord <= i.indnkeyatts ORDER BY k.ord",
            1, (const Oid[]){OID_TEXT}, (const char *const[]){relidbuf}, errbuf,
            errsize);
        if (res == NULL)
            return false;
        if (PQntuples(res) != rel->nkeys)
        {
            snprintf(errbuf, errsize,
                     "primary key of %s.%s is missing or changed; full reload "
                     "required",
                     rel->schema_name, rel->table_name);
            PQclear(res);
            return false;
        }
        for (j = 0; j < rel->nkeys; j++)
        {
            if (strcmp(PQgetvalue(res, j, 0), rel->keys[j].name) != 0)
            {
                snprintf(errbuf, errsize,
                         "primary key order of %s.%s is incompatible with "
                         "registered metadata",
                         rel->schema_name, rel->table_name);
                PQclear(res);
                return false;
            }
        }
        PQclear(res);

        /* Validate that the publication publishes every baseline column. */
        values[0] = publication;
        values[1] = rel->schema_name;
        values[2] = rel->table_name;
        res = sql_exec_params(
            sql,
            "SELECT a.attname::text "
            "FROM pg_publication_tables pt "
            "CROSS JOIN LATERAL unnest(pt.attnames) WITH ORDINALITY AS "
            "a(attname, ord) "
            "WHERE pt.pubname::text = $1 AND pt.schemaname::text = $2 "
            "AND pt.tablename::text = $3 ORDER BY a.ord",
            3, params, values, errbuf, errsize);
        if (res == NULL)
            return false;
        if (PQntuples(res) != rel->ncols)
        {
            snprintf(errbuf, errsize,
                     "publication \"%s\" does not publish all columns of %s.%s",
                     publication, rel->schema_name, rel->table_name);
            PQclear(res);
            return false;
        }
        for (j = 0; j < rel->ncols; j++)
        {
            if (strcmp(PQgetvalue(res, j, 0), rel->cols[j].name) != 0)
            {
                snprintf(errbuf, errsize,
                         "publication \"%s\" column list for %s.%s differs "
                         "from the registered baseline",
                         publication, rel->schema_name, rel->table_name);
                PQclear(res);
                return false;
            }
        }
        PQclear(res);

        /* Cross-check key metadata against the registered column baseline. */
        for (j = 0; j < rel->nkeys; j++)
        {
            int k;
            int found = -1;

            for (k = 0; k < rel->ncols; k++)
            {
                if (rel->cols[k].is_key &&
                    strcmp(rel->cols[k].name, rel->keys[j].name) == 0)
                {
                    found = k;
                    break;
                }
            }
            if (found < 0 || rel->cols[found].type_oid != rel->keys[j].type_oid ||
                rel->cols[found].type_mod != rel->keys[j].type_mod ||
                rel->cols[found].collation_oid != rel->keys[j].collation_oid)
            {
                snprintf(errbuf, errsize,
                         "logical key metadata mismatch for %s.%s",
                         rel->schema_name, rel->table_name);
                return false;
            }
        }
    }
    return true;
}

static bool load_durable_state(PGconn *sql, DurableState *state, char *errbuf,
                               size_t errsize)
{
    PGresult *res;

    memset(state, 0, sizeof(*state));
    res = sql_exec(sql,
                   "SELECT generation::text, system_identifier::text, "
                   "database_oid::text, database_name, slot_name, "
                   "publication_name, plugin::text, consistent_point::text, "
                   "initial_version::text, last_applied_version::text, "
                   "last_applied_commit_lsn::text, last_applied_end_lsn::text, "
                   "applied_transactions::text, applied_events::text, status, "
                   "invalid_reason "
                   "FROM _change_tracking.logical_state WHERE singleton",
                   errbuf, errsize);
    if (res == NULL)
        return false;
    if (PQntuples(res) != 1)
    {
        snprintf(errbuf, errsize,
                 "logical state is not initialized; run bootstrap before "
                 "starting the consumer");
        PQclear(res);
        return false;
    }
    state->generation = result_get_copy(res, 0, 0);
    state->system_identifier = parse_i64_text(PQgetvalue(res, 0, 1), "system_identifier");
    state->database_oid = parse_u32_text(PQgetvalue(res, 0, 2), "database_oid");
    state->database_name = result_get_copy(res, 0, 3);
    state->slot_name = result_get_copy(res, 0, 4);
    state->publication_name = result_get_copy(res, 0, 5);
    state->plugin = result_get_copy(res, 0, 6);
    state->consistent_point = parse_lsn(PQgetvalue(res, 0, 7));
    state->initial_version = parse_i64_text(PQgetvalue(res, 0, 8), "initial_version");
    state->last_applied_version =
        parse_i64_text(PQgetvalue(res, 0, 9), "last_applied_version");
    state->last_applied_commit_lsn = parse_lsn(PQgetvalue(res, 0, 10));
    state->last_applied_end_lsn = parse_lsn(PQgetvalue(res, 0, 11));
    state->applied_transactions =
        parse_i64_text(PQgetvalue(res, 0, 12), "applied_transactions");
    state->applied_events = parse_i64_text(PQgetvalue(res, 0, 13), "applied_events");
    state->status = result_get_copy(res, 0, 14);
    state->invalid_reason = result_get_copy(res, 0, 15);
    PQclear(res);

    if (state->consistent_point == UINT64_MAX ||
        state->last_applied_commit_lsn == UINT64_MAX ||
        state->last_applied_end_lsn == UINT64_MAX ||
        state->system_identifier == INT64_MIN ||
        state->database_oid == UINT32_MAX ||
        state->initial_version == INT64_MIN ||
        state->last_applied_version == INT64_MIN ||
        state->applied_transactions == INT64_MIN ||
        state->applied_events == INT64_MIN)
    {
        snprintf(errbuf, errsize, "%s", g_err[0] ? g_err : "invalid logical state");
        return false;
    }
    return true;
}

static void free_durable_state(DurableState *state)
{
    free(state->generation);
    free(state->database_name);
    free(state->slot_name);
    free(state->publication_name);
    free(state->plugin);
    free(state->status);
    free(state->invalid_reason);
}

static bool parse_tuple(Reader *r, RelationDef *rel, TupleVal *vals,
                        const char *context)
{
    uint16_t ncols;
    int i;

    if (!read_u16(r, &ncols))
        return false;
    if ((int)ncols != rel->ncols)
    {
        set_error("%s tuple for %s.%s has %u columns, expected %d", context,
                  rel->schema_name, rel->table_name, ncols, rel->ncols);
        return false;
    }
    for (i = 0; i < rel->ncols; i++)
    {
        uint8_t kind;

        memset(&vals[i], 0, sizeof(vals[i]));
        if (!read_u8(r, &kind))
            return false;
        vals[i].kind = (char)kind;
        if (kind == 'n' || kind == 'u')
            continue;
        if (kind == 't')
        {
            uint32_t len;
            const uint8_t *data;

            if (!read_u32(r, &len) || !read_bytes(r, len, &data))
                return false;
            vals[i].data = data;
            vals[i].len = len;
            continue;
        }
        if (kind == 'b')
        {
            set_error("binary tuple data is not supported");
            return false;
        }
        set_error("unknown tuple column kind '%c'", kind);
        return false;
    }
    return true;
}

static bool extract_key_values(RelationDef *rel, TupleVal *vals,
                               char ***out_values, const char *context)
{
    size_t total = (size_t)rel->nkeys * sizeof(char *);
    char **values;
    char *cursor;
    int i;

    for (i = 0; i < rel->nkeys; i++)
    {
        int idx = rel->key_col_index[i];
        TupleVal *tv;

        if (idx < 0 || idx >= rel->ncols)
        {
            set_error("%s: no relation column map for key column \"%s\"",
                      context, rel->keys[i].name);
            return false;
        }
        tv = &vals[idx];
        if (tv->kind != 't')
        {
            set_error("%s: key column \"%s\" of %s.%s is missing or unavailable",
                      context, rel->keys[i].name, rel->schema_name,
                      rel->table_name);
            return false;
        }
        if ((size_t)tv->len + 1 > SIZE_MAX - total)
        {
            set_error("%s: key value is too large", context);
            return false;
        }
        total += (size_t)tv->len + 1;
    }
    values = xmalloc(total);
    cursor = (char *)values + (size_t)rel->nkeys * sizeof(char *);
    for (i = 0; i < rel->nkeys; i++)
    {
        TupleVal *tv = &vals[rel->key_col_index[i]];

        values[i] = cursor;
        memcpy(cursor, tv->data, tv->len);
        cursor[tv->len] = '\0';
        cursor += (size_t)tv->len + 1;
    }
    *out_values = values;
    return true;
}

static void free_key_values(RelationDef *rel, char **values)
{
    (void)rel;
    free(values);
}

static bool send_status_update(PGconn *repl, uint64_t lsn)
{
    uint8_t message[34];
    uint64_t client_time = (uint64_t)client_time_usec();
    int i;

    /* Standby status update: 'r', write_lsn, flush_lsn, apply_lsn, time, 0 */
    message[0] = 'r';
    for (i = 0; i < 8; i++)
        message[1 + i] = (uint8_t)(lsn >> (56 - i * 8));
    for (i = 0; i < 8; i++)
        message[9 + i] = (uint8_t)(lsn >> (56 - i * 8));
    for (i = 0; i < 8; i++)
        message[17 + i] = (uint8_t)(lsn >> (56 - i * 8));
    for (i = 0; i < 8; i++)
        message[25 + i] = (uint8_t)(client_time >> (56 - i * 8));
    message[33] = 0;

    if (PQputCopyData(repl, (const char *)message, sizeof(message)) != 1)
    {
        set_error("could not send standby status update: %s",
                  PQerrorMessage(repl));
        return false;
    }
    if (PQflush(repl) != 0)
    {
        for (i = 0; i < 1000; i++)
        {
            struct pollfd pfd;
            int rc;

            pfd.fd = PQsocket(repl);
            pfd.events = POLLOUT;
            pfd.revents = 0;
            rc = poll(&pfd, 1, 100);
            if (rc < 0 && errno == EINTR)
                continue;
            if (rc < 0)
                break;
            if (PQflush(repl) == 0)
                return true;
            if (PQstatus(repl) != CONNECTION_OK)
                break;
        }
        set_error("could not flush standby status update: %s",
                  PQerrorMessage(repl));
        return false;
    }
    return true;
}

static void free_cmd(Cmd *cmd)
{
    free(cmd->keys);
    free(cmd->old_keys);
    cmd->keys = NULL;
    cmd->old_keys = NULL;
}

static void shared_init(Shared *shared)
{
    int fds[2];

    memset(shared, 0, sizeof(*shared));
    pthread_mutex_init(&shared->mu, NULL);
    pthread_cond_init(&shared->not_empty, NULL);
    pthread_cond_init(&shared->not_full, NULL);
    shared->cap = 8192;
    shared->queue = xmalloc((size_t)shared->cap * sizeof(Cmd));
    if (pipe(fds) != 0)
    {
        fprintf(stderr, "pgct_logical_consumer: pipe failed: %s\n",
                strerror(errno));
        exit(1);
    }
    fcntl(fds[0], F_SETFL, O_NONBLOCK);
    fcntl(fds[1], F_SETFL, O_NONBLOCK);
    shared->wake_read = fds[0];
    shared->wake_write = fds[1];
}

static void shared_notify(Shared *shared)
{
    char byte = 1;

    (void)write(shared->wake_write, &byte, 1);
}

static void shared_set_error(Shared *shared, bool mark_invalid,
                             const char *message)
{
    pthread_mutex_lock(&shared->mu);
    if (!shared->error)
    {
        shared->error = true;
        shared->mark_invalid = mark_invalid;
        snprintf(shared->error_msg, sizeof(shared->error_msg), "%s", message);
    }
    shared->stop = true;
    pthread_cond_broadcast(&shared->not_empty);
    pthread_cond_broadcast(&shared->not_full);
    pthread_mutex_unlock(&shared->mu);
    shared_notify(shared);
}

static void shared_request_stop(Shared *shared)
{
    pthread_mutex_lock(&shared->mu);
    shared->stop = true;
    pthread_cond_broadcast(&shared->not_empty);
    pthread_cond_broadcast(&shared->not_full);
    pthread_mutex_unlock(&shared->mu);
    shared_notify(shared);
}

static void shared_update_durable(Shared *shared, int64_t version,
                                  uint64_t commit_lsn, uint64_t end_lsn)
{
    pthread_mutex_lock(&shared->mu);
    shared->durable_version = version;
    shared->durable_commit_lsn = commit_lsn;
    shared->durable_end_lsn = end_lsn;
    pthread_mutex_unlock(&shared->mu);
    shared_notify(shared);
}

static uint64_t shared_get_commit_lsn(Shared *shared)
{
    uint64_t value;

    pthread_mutex_lock(&shared->mu);
    value = shared->durable_commit_lsn;
    pthread_mutex_unlock(&shared->mu);
    return value;
}

static uint64_t shared_get_end_lsn(Shared *shared)
{
    uint64_t value;

    pthread_mutex_lock(&shared->mu);
    value = shared->durable_end_lsn;
    pthread_mutex_unlock(&shared->mu);
    return value;
}

static bool shared_is_stopping(Shared *shared)
{
    bool value;

    pthread_mutex_lock(&shared->mu);
    value = shared->stop || shared->error;
    pthread_mutex_unlock(&shared->mu);
    return value;
}

static bool queue_push(Shared *shared, Cmd *cmd)
{
    pthread_mutex_lock(&shared->mu);
    while (shared->count == shared->cap && !shared->stop && !shared->error)
        pthread_cond_wait(&shared->not_full, &shared->mu);
    if (shared->stop || shared->error)
    {
        pthread_mutex_unlock(&shared->mu);
        free_cmd(cmd);
        return false;
    }
    shared->queue[(shared->head + shared->count) % shared->cap] = *cmd;
    shared->count++;
    pthread_cond_signal(&shared->not_empty);
    pthread_mutex_unlock(&shared->mu);
    return true;
}

/* Returns 1 for a command, 0 for timeout, -1 for stop/error. */
static int queue_pop(Shared *shared, Cmd *out, int timeout_ms)
{
    int rc = 0;

    pthread_mutex_lock(&shared->mu);
    while (shared->count == 0 && !shared->stop && !shared->error)
    {
        if (timeout_ms < 0)
        {
            pthread_cond_wait(&shared->not_empty, &shared->mu);
        }
        else
        {
            struct timespec ts;
            int64_t nsec;

            clock_gettime(CLOCK_REALTIME, &ts);
            nsec = (int64_t)ts.tv_nsec + (int64_t)timeout_ms * 1000000LL;
            ts.tv_sec += nsec / 1000000000LL;
            ts.tv_nsec = nsec % 1000000000LL;
            rc = pthread_cond_timedwait(&shared->not_empty, &shared->mu, &ts);
            if (rc == ETIMEDOUT)
            {
                pthread_mutex_unlock(&shared->mu);
                return 0;
            }
        }
    }
    if (shared->count > 0)
    {
        *out = shared->queue[shared->head];
        shared->head = (shared->head + 1) % shared->cap;
        shared->count--;
        pthread_cond_signal(&shared->not_full);
        pthread_mutex_unlock(&shared->mu);
        return 1;
    }
    pthread_mutex_unlock(&shared->mu);
    return -1;
}

static void shared_cleanup_queue(Shared *shared)
{
    int i;

    for (i = 0; i < shared->count; i++)
    {
        Cmd *cmd = &shared->queue[(shared->head + i) % shared->cap];

        free_cmd(cmd);
    }
    shared->count = 0;
    close(shared->wake_read);
    close(shared->wake_write);
    pthread_cond_destroy(&shared->not_empty);
    pthread_cond_destroy(&shared->not_full);
    pthread_mutex_destroy(&shared->mu);
    free(shared->queue);
    shared->queue = NULL;
}

static void writer_fail(StreamCtx *ctx, bool mark_invalid, const char *fmt, ...)
{
    char message[1024];
    va_list ap;

    va_start(ap, fmt);
    vsnprintf(message, sizeof(message), fmt, ap);
    va_end(ap);
    shared_set_error(ctx->shared, mark_invalid, message);
}

static void reader_fail(ReaderCtx *ctx, bool mark_invalid, const char *fmt, ...)
{
    char message[1024];
    va_list ap;

    va_start(ap, fmt);
    vsnprintf(message, sizeof(message), fmt, ap);
    va_end(ap);
    shared_set_error(ctx->shared, mark_invalid, message);
}

static void mark_state_invalid(PGconn *sql, const char *reason)
{
    Oid types[1] = {OID_TEXT};
    const char *values[1] = {reason};
    PGresult *res;
    char errbuf[512];

    if (sql == NULL || PQstatus(sql) != CONNECTION_OK)
        return;
    res = PQexecParams(
        sql,
        "UPDATE _change_tracking.logical_state "
        "SET status = 'invalid', invalid_reason = $1, "
        "updated_at = pg_catalog.clock_timestamp() "
        "WHERE singleton",
        1, types, values, NULL, NULL, 0);
    if (res == NULL || PQresultStatus(res) != PGRES_COMMAND_OK)
    {
        copy_pg_result_error(res, sql, errbuf, sizeof(errbuf));
        fprintf(stderr,
                "pgct_logical_consumer: warning: could not mark logical state "
                "invalid: %s\n",
                errbuf);
    }
    if (res != NULL)
        PQclear(res);
}

static void free_pending_event(PendingEvent *event)
{
    free(event->keys);
    event->keys = NULL;
}

typedef struct TextBuf
{
    char *data;
    size_t len;
    size_t cap;
} TextBuf;

static void tb_init(TextBuf *b)
{
    b->cap = 256;
    b->len = 0;
    b->data = xmalloc(b->cap);
}

static void tb_reserve(TextBuf *b, size_t extra)
{
    if (b->len + extra + 1 > b->cap)
    {
        while (b->len + extra + 1 > b->cap)
            b->cap *= 2;
        b->data = realloc(b->data, b->cap);
        if (b->data == NULL)
        {
            fprintf(stderr, "pgct_logical_consumer: out of memory\n");
            exit(1);
        }
    }
}

static void tb_putc(TextBuf *b, char c)
{
    tb_reserve(b, 1);
    b->data[b->len++] = c;
    b->data[b->len] = '\0';
}

static void tb_puts(TextBuf *b, const char *s)
{
    size_t n = strlen(s);

    tb_reserve(b, n);
    memcpy(b->data + b->len, s, n);
    b->len += n;
    b->data[b->len] = '\0';
}

static void tb_put_array_elem(TextBuf *b, const char *s)
{
    const unsigned char *p = (const unsigned char *)s;

    tb_putc(b, '"');
    for (; *p != '\0'; p++)
    {
        if (*p == '"' || *p == '\\')
            tb_putc(b, '\\');
        tb_putc(b, (char)*p);
    }
    tb_putc(b, '"');
}

static bool flush_pending_events(StreamCtx *ctx)
{
    int total = ctx->pending_event_count;
    bool *handled;
    int i;
    int64_t fn_start = g_debug ? now_mono_ns() : 0;

    if (total == 0)
        return true;
    handled = xmalloc((size_t)total * sizeof(bool));
    memset(handled, 0, (size_t)total * sizeof(bool));

    for (i = 0; i < total; i++)
    {
        RelationDef *rel;
        int count_rel = 0;
        int j;
        int per_row;
        int row = 0;
        TextBuf *bufs;
        Oid *param_types;
        const char **param_values;
        PGresult *res;
        char errbuf[512];
        int64_t ins_start;

        if (handled[i])
            continue;
        rel = ctx->pending_events[i].rel;
        for (j = i; j < total; j++)
        {
            if (!handled[j] && ctx->pending_events[j].rel == rel)
                count_rel++;
        }
        per_row = rel->nkeys + 3;
        bufs = xmalloc((size_t)per_row * sizeof(TextBuf));
        param_types = xmalloc((size_t)per_row * sizeof(Oid));
        param_values = xmalloc((size_t)per_row * sizeof(char *));
        for (j = 0; j < per_row; j++)
        {
            tb_init(&bufs[j]);
            tb_putc(&bufs[j], '{');
        }

        for (j = i; j < total; j++)
        {
            PendingEvent *event;
            int k;

            if (handled[j] || ctx->pending_events[j].rel != rel)
                continue;
            event = &ctx->pending_events[j];
            handled[j] = true;
            for (k = 0; k < rel->nkeys; k++)
            {
                if (row > 0)
                    tb_putc(&bufs[k], ',');
                tb_put_array_elem(&bufs[k], event->keys[k]);
            }
            if (row > 0)
            {
                tb_putc(&bufs[rel->nkeys], ',');
                tb_putc(&bufs[rel->nkeys + 1], ',');
                tb_putc(&bufs[rel->nkeys + 2], ',');
            }
            tb_puts(&bufs[rel->nkeys], event->version_str);
            tb_put_array_elem(&bufs[rel->nkeys + 1], event->op_str);
            tb_puts(&bufs[rel->nkeys + 2], event->order_str);
            row++;
        }
        for (j = 0; j < per_row; j++)
        {
            tb_putc(&bufs[j], '}');
            param_values[j] = bufs[j].data;
        }
        for (j = 0; j < rel->nkeys; j++)
            param_types[j] = (Oid)rel->keys[j].array_type_oid;
        param_types[rel->nkeys] = OID_INT8_ARRAY;
        param_types[rel->nkeys + 1] = OID_BPCHAR_ARRAY;
        param_types[rel->nkeys + 2] = OID_INT8_ARRAY;

        ins_start = now_mono_ms();
        {
            int64_t ns0 = g_debug ? now_mono_ns() : 0;

            res = sql_exec_params(ctx->sql, rel->array_insert_sql, per_row,
                                  param_types,
                                  (const char *const *)param_values, errbuf,
                                  sizeof(errbuf));
            if (g_debug)
                g_dbg_insert_ns += now_mono_ns() - ns0;
        }
        if (getenv("PGCT_LOGICAL_DEBUG") != NULL)
            fprintf(stderr,
                    "debug: insert array rows=%d params=%d ms=%" PRId64 "\n",
                    count_rel, per_row, now_mono_ms() - ins_start);
        for (j = 0; j < per_row; j++)
            free(bufs[j].data);
        free(bufs);
        free(param_types);
        free(param_values);
        if (res == NULL)
        {
            writer_fail(ctx, PQstatus(ctx->sql) == CONNECTION_OK,
                        "could not apply event batch for %s.%s: %s",
                        rel->schema_name, rel->table_name, errbuf);
            return false;
        }
        PQclear(res);
    }

    for (i = 0; i < total; i++)
        free_pending_event(&ctx->pending_events[i]);
    ctx->pending_event_count = 0;
    free(handled);
    if (g_debug)
        g_dbg_events_fn_ns += now_mono_ns() - fn_start;
    return true;
}

static bool allocate_transaction_version(StreamCtx *ctx)
{
    if (ctx->tx_version != 0)
        return true;
    if (ctx->pending_version == INT64_MAX)
    {
        writer_fail(ctx, true, "version counter exhausted");
        return false;
    }
    ctx->tx_version = (uint64_t)(ctx->pending_version + 1);
    return true;
}

static bool insert_event(StreamCtx *ctx, RelationDef *rel, char **key_values,
                         char operation)
{
    PendingEvent *event;

    if (!allocate_transaction_version(ctx))
        return false;
    if (ctx->pending_events == NULL)
    {
        ctx->pending_event_cap = EVENT_CHUNK_MAX;
        ctx->pending_events =
            xmalloc((size_t)ctx->pending_event_cap * sizeof(PendingEvent));
        memset(ctx->pending_events, 0,
               (size_t)ctx->pending_event_cap * sizeof(PendingEvent));
    }
    if (ctx->pending_event_count >= ctx->pending_event_cap)
    {
        if (!flush_pending_events(ctx))
            return false;
    }
    event = &ctx->pending_events[ctx->pending_event_count];
    ctx->tx_order++;
    event->rel = rel;
    event->version = (int64_t)ctx->tx_version;
    event->order = ctx->tx_order;
    event->operation = operation;
    snprintf(event->version_str, sizeof(event->version_str), "%" PRId64,
             event->version);
    snprintf(event->order_str, sizeof(event->order_str), "%" PRId64,
             event->order);
    event->op_str[0] = operation;
    event->op_str[1] = '\0';
    event->keys = key_values;
    ctx->pending_event_count++;
    ctx->tx_events++;
    if (ctx->pending_event_count >= EVENT_CHUNK_MAX)
        return flush_pending_events(ctx);
    return true;
}

static bool compare_keys(StreamCtx *ctx, RelationDef *rel, char **old_values,
                         char **new_values, bool *equal)
{
    PGresult *res;
    char errbuf[512];
    Oid param_types[64];
    const char *param_values[64];
    int i;

    if (rel->nkeys * 2 > 64)
    {
        writer_fail(ctx, true, "too many primary key columns for comparison");
        return false;
    }
    for (i = 0; i < rel->nkeys; i++)
    {
        param_types[i * 2] = (Oid)rel->keys[i].type_oid;
        param_values[i * 2] = old_values[i];
        param_types[i * 2 + 1] = (Oid)rel->keys[i].type_oid;
        param_values[i * 2 + 1] = new_values[i];
    }
    res = sql_exec_params(ctx->sql, rel->compare_sql, rel->nkeys * 2,
                          param_types, param_values, errbuf, sizeof(errbuf));
    if (res == NULL)
    {
        writer_fail(ctx, PQstatus(ctx->sql) == CONNECTION_OK,
                    "could not compare primary key of %s.%s: %s",
                    rel->schema_name, rel->table_name, errbuf);
        return false;
    }
    *equal = (PQgetvalue(res, 0, 0)[0] == 't');
    PQclear(res);
    return true;
}

static bool handle_relation(ReaderCtx *ctx, Reader *r)
{
    uint32_t relid;
    const char *schema;
    const char *table;
    uint8_t replident;
    uint16_t ncols;
    RelationDef *rel;
    int i;
    bool seen_key[64];

    if (!read_u32(r, &relid) || !read_cstr(r, &schema) || !read_cstr(r, &table) ||
        !read_u8(r, &replident) || !read_u16(r, &ncols))
    {
        reader_fail(ctx, true, "malformed Relation message: %s", g_err);
        return false;
    }
    rel = find_relation(ctx->rels, ctx->nrels, relid);
    if (rel == NULL)
    {
        reader_fail(ctx, true,
                    "Relation message for unregistered relation oid %u; full "
                    "reload required",
                    relid);
        return false;
    }
    if (strcmp(schema, rel->schema_name) != 0 ||
        strcmp(table, rel->table_name) != 0)
    {
        reader_fail(ctx, true,
                    "Relation message identity %s.%s does not match "
                    "registered %s.%s; full reload required",
                    schema, table, rel->schema_name, rel->table_name);
        return false;
    }
    if (replident != 'd')
    {
        reader_fail(ctx, true,
                    "Relation message for %s.%s has incompatible replica "
                    "identity '%c'; full reload required",
                    rel->schema_name, rel->table_name, (char)replident);
        return false;
    }
    if ((int)ncols != rel->ncols)
    {
        reader_fail(ctx, true,
                    "Relation message for %s.%s has %u columns, registered "
                    "baseline has %d; full reload required",
                    rel->schema_name, rel->table_name, ncols, rel->ncols);
        return false;
    }
    if (rel->nkeys > 64)
    {
        reader_fail(ctx, true, "too many primary key columns");
        return false;
    }
    for (i = 0; i < rel->nkeys; i++)
        seen_key[i] = false;
    for (i = 0; i < rel->ncols; i++)
    {
        uint8_t flags;
        const char *name;
        uint32_t type_oid;
        int32_t type_mod;
        ColumnDef *col = &rel->cols[i];
        bool is_key;

        if (!read_u8(r, &flags) || !read_cstr(r, &name) ||
            !read_u32(r, &type_oid) || !read_i32(r, &type_mod))
        {
            reader_fail(ctx, true, "malformed Relation message: %s", g_err);
            return false;
        }
        if ((flags & ~1u) != 0)
        {
            reader_fail(ctx, true,
                        "Relation message for %s.%s has unsupported column "
                        "flags %u",
                        rel->schema_name, rel->table_name, flags);
            return false;
        }
        is_key = (flags & 1u) != 0;
        if (strcmp(name, col->name) != 0 || type_oid != col->type_oid ||
            type_mod != col->type_mod || is_key != col->is_key)
        {
            reader_fail(ctx, true,
                        "Relation message for %s.%s column %d (%s) does not "
                        "match registered baseline; full reload required",
                        rel->schema_name, rel->table_name, i + 1, name);
            return false;
        }
        if (is_key)
        {
            int k;
            bool matched = false;

            for (k = 0; k < rel->nkeys; k++)
            {
                if (strcmp(rel->keys[k].name, name) == 0)
                {
                    rel->key_col_index[k] = i;
                    seen_key[k] = true;
                    matched = true;
                    break;
                }
            }
            if (!matched)
            {
                reader_fail(ctx, true,
                            "Relation message key column %s is not in "
                            "registered primary key",
                            name);
                return false;
            }
        }
    }
    if (!ensure_message_consumed(r, "Relation"))
    {
        reader_fail(ctx, true, "%s", g_err);
        return false;
    }
    for (i = 0; i < rel->nkeys; i++)
    {
        if (!seen_key[i])
        {
            reader_fail(ctx, true,
                        "Relation message for %s.%s is missing primary key "
                        "column %s; full reload required",
                        rel->schema_name, rel->table_name, rel->keys[i].name);
            return false;
        }
    }
    rel->map_valid = true;
    return true;
}

static bool handle_insert(ReaderCtx *ctx, Reader *r)
{
    uint32_t relid;
    uint8_t marker;
    RelationDef *rel;
    TupleVal *vals;
    char **keys = NULL;
    Cmd cmd;
    bool ok = false;

    if (!read_u32(r, &relid) || !read_u8(r, &marker) || marker != 'N')
    {
        set_error("malformed Insert message");
        return false;
    }
    rel = find_relation(ctx->rels, ctx->nrels, relid);
    if (rel == NULL || !rel->map_valid)
    {
        set_error("Insert references relation oid %u without a valid map", relid);
        return false;
    }
    vals = xmalloc((size_t)rel->ncols * sizeof(TupleVal));
    if (!parse_tuple(r, rel, vals, "Insert") ||
        !extract_key_values(rel, vals, &keys, "Insert"))
        goto done;
    if (!ensure_message_consumed(r, "Insert"))
        goto done;
    if (!ctx->skip_tx)
    {
        memset(&cmd, 0, sizeof(cmd));
        cmd.type = CMD_EVENT;
        cmd.rel = rel;
        cmd.operation = 'I';
        cmd.keys = keys;
        keys = NULL;
        if (!queue_push(ctx->shared, &cmd))
            goto done;
    }
    ok = true;
done:
    free_key_values(rel, keys);
    free(vals);
    return ok;
}

static bool handle_update(ReaderCtx *ctx, Reader *r)
{
    uint32_t relid;
    uint8_t action;
    RelationDef *rel;
    TupleVal *oldvals = NULL;
    TupleVal *newvals = NULL;
    char **oldkeys = NULL;
    char **newkeys = NULL;
    bool has_old = false;
    Cmd cmd;
    bool ok = false;

    if (!read_u32(r, &relid) || !read_u8(r, &action))
    {
        set_error("malformed Update message");
        return false;
    }
    rel = find_relation(ctx->rels, ctx->nrels, relid);
    if (rel == NULL || !rel->map_valid)
    {
        set_error("Update references relation oid %u without a valid map", relid);
        return false;
    }
    if (action == 'K' || action == 'O')
    {
        has_old = true;
        oldvals = xmalloc((size_t)rel->ncols * sizeof(TupleVal));
        if (!parse_tuple(r, rel, oldvals, "Update old"))
            goto done;
        if (!read_u8(r, &action) || action != 'N')
        {
            set_error("Update message missing new tuple marker");
            goto done;
        }
    }
    else if (action != 'N')
    {
        set_error("Update message has unexpected marker '%c'", action);
        goto done;
    }
    newvals = xmalloc((size_t)rel->ncols * sizeof(TupleVal));
    if (!parse_tuple(r, rel, newvals, "Update new") ||
        !extract_key_values(rel, newvals, &newkeys, "Update new"))
        goto done;
    if (has_old)
    {
        if (!extract_key_values(rel, oldvals, &oldkeys, "Update old"))
            goto done;
    }
    if (!ensure_message_consumed(r, "Update"))
        goto done;
    if (!ctx->skip_tx)
    {
        memset(&cmd, 0, sizeof(cmd));
        if (has_old)
        {
            cmd.type = CMD_UPDATE;
            cmd.rel = rel;
            cmd.keys = newkeys;
            cmd.old_keys = oldkeys;
            newkeys = NULL;
            oldkeys = NULL;
        }
        else
        {
            cmd.type = CMD_EVENT;
            cmd.rel = rel;
            cmd.operation = 'U';
            cmd.keys = newkeys;
            newkeys = NULL;
        }
        if (!queue_push(ctx->shared, &cmd))
            goto done;
    }
    ok = true;
done:
    free_key_values(rel, oldkeys);
    free_key_values(rel, newkeys);
    free(oldvals);
    free(newvals);
    return ok;
}

static bool handle_delete(ReaderCtx *ctx, Reader *r)
{
    uint32_t relid;
    uint8_t marker;
    RelationDef *rel;
    TupleVal *oldvals = NULL;
    char **keys = NULL;
    Cmd cmd;
    bool ok = false;

    if (!read_u32(r, &relid) || !read_u8(r, &marker) ||
        (marker != 'K' && marker != 'O'))
    {
        set_error("malformed Delete message");
        return false;
    }
    rel = find_relation(ctx->rels, ctx->nrels, relid);
    if (rel == NULL || !rel->map_valid)
    {
        set_error("Delete references relation oid %u without a valid map", relid);
        return false;
    }
    oldvals = xmalloc((size_t)rel->ncols * sizeof(TupleVal));
    if (!parse_tuple(r, rel, oldvals, "Delete") ||
        !extract_key_values(rel, oldvals, &keys, "Delete"))
        goto done;
    if (!ensure_message_consumed(r, "Delete"))
        goto done;
    if (!ctx->skip_tx)
    {
        memset(&cmd, 0, sizeof(cmd));
        cmd.type = CMD_EVENT;
        cmd.rel = rel;
        cmd.operation = 'D';
        cmd.keys = keys;
        keys = NULL;
        if (!queue_push(ctx->shared, &cmd))
            goto done;
    }
    ok = true;
done:
    free_key_values(rel, keys);
    free(oldvals);
    return ok;
}

static bool handle_truncate(ReaderCtx *ctx, Reader *r)
{
    uint32_t nrels;
    uint8_t flags;
    uint32_t i;

    if (!read_u32(r, &nrels) || !read_u8(r, &flags))
    {
        reader_fail(ctx, true, "malformed Truncate message: %s", g_err);
        return false;
    }
    for (i = 0; i < nrels; i++)
    {
        uint32_t relid;

        if (!read_u32(r, &relid))
        {
            reader_fail(ctx, true, "malformed Truncate message: %s", g_err);
            return false;
        }
    }
    if (!ensure_message_consumed(r, "Truncate"))
    {
        reader_fail(ctx, true, "%s", g_err);
        return false;
    }
    reader_fail(ctx, true,
                "TRUNCATE message received (relations=%u flags=%u); "
                "synchronization is invalidated and requires a fresh load",
                nrels, flags);
    return false;
}

static bool handle_begin(ReaderCtx *ctx, Reader *r)
{
    uint64_t final_lsn;
    uint64_t commit_time;
    uint32_t xid;
    Cmd cmd;

    if (!read_u64(r, &final_lsn) || !read_u64(r, &commit_time) ||
        !read_u32(r, &xid))
    {
        reader_fail(ctx, true, "malformed Begin message: %s", g_err);
        return false;
    }
    if (!ensure_message_consumed(r, "Begin"))
    {
        reader_fail(ctx, true, "%s", g_err);
        return false;
    }
    if (ctx->in_tx)
    {
        reader_fail(ctx, true, "Begin received while transaction already open");
        return false;
    }
    if (final_lsn == 0)
    {
        reader_fail(ctx, true, "Begin message has invalid final_lsn 0/0");
        return false;
    }
    ctx->in_tx = true;
    ctx->tx_final_lsn = final_lsn;
    ctx->skip_tx = (final_lsn <= shared_get_commit_lsn(ctx->shared));
    if (!ctx->skip_tx)
    {
        memset(&cmd, 0, sizeof(cmd));
        cmd.type = CMD_BEGIN;
        cmd.lsn = final_lsn;
        if (!queue_push(ctx->shared, &cmd))
            return false;
    }
    return true;
}

static bool handle_commit(ReaderCtx *ctx, Reader *r)
{
    uint8_t flags;
    uint64_t commit_lsn;
    uint64_t end_lsn;
    uint64_t commit_time;
    Cmd cmd;

    if (!read_u8(r, &flags) || !read_u64(r, &commit_lsn) ||
        !read_u64(r, &end_lsn) || !read_u64(r, &commit_time))
    {
        reader_fail(ctx, true, "malformed Commit message: %s", g_err);
        return false;
    }
    if (!ensure_message_consumed(r, "Commit"))
    {
        reader_fail(ctx, true, "%s", g_err);
        return false;
    }
    if (flags != 0)
    {
        reader_fail(ctx, true, "Commit message has unsupported flags %u", flags);
        return false;
    }
    if (!ctx->in_tx)
    {
        reader_fail(ctx, true, "Commit received without an open transaction");
        return false;
    }
    if (commit_lsn != ctx->tx_final_lsn)
    {
        reader_fail(ctx, true,
                    "Commit LSN does not match Begin final_lsn");
        return false;
    }
    if (ctx->skip_tx)
    {
        uint64_t durable_commit = shared_get_commit_lsn(ctx->shared);
        uint64_t durable_end = shared_get_end_lsn(ctx->shared);

        if (commit_lsn > durable_commit || end_lsn > durable_end ||
            (commit_lsn == durable_commit && end_lsn != durable_end))
        {
            reader_fail(ctx, true,
                        "redelivered commit is beyond durable checkpoint; "
                        "refusing to skip");
            return false;
        }
        ctx->in_tx = false;
        ctx->skip_tx = false;
        if (!send_status_update(ctx->repl, durable_end))
        {
            reader_fail(ctx, false, "%s", g_err);
            return false;
        }
        ctx->last_feedback_mono_ms = now_mono_ms();
        return true;
    }
    memset(&cmd, 0, sizeof(cmd));
    cmd.type = CMD_COMMIT;
    cmd.lsn = commit_lsn;
    cmd.end_lsn = end_lsn;
    ctx->in_tx = false;
    if (!queue_push(ctx->shared, &cmd))
        return false;
    return true;
}

static bool handle_logical_message(ReaderCtx *ctx, const uint8_t *data,
                                   size_t len)
{
    Reader r;
    uint8_t type;
    bool ok = true;

    r.data = data;
    r.len = len;
    r.pos = 0;
    g_err[0] = '\0';
    if (!read_u8(&r, &type))
    {
        reader_fail(ctx, true, "empty logical message: %s", g_err);
        return false;
    }
    if (g_debug)
        g_dbg_types[type]++;
    switch (type)
    {
    case 'B':
        ok = handle_begin(ctx, &r);
        break;
    case 'C':
        ok = handle_commit(ctx, &r);
        break;
    case 'R':
        ok = handle_relation(ctx, &r);
        break;
    case 'I':
        if (!ctx->in_tx)
        {
            reader_fail(ctx, true, "Insert received outside transaction");
            return false;
        }
        ok = handle_insert(ctx, &r);
        break;
    case 'U':
        if (!ctx->in_tx)
        {
            reader_fail(ctx, true, "Update received outside transaction");
            return false;
        }
        ok = handle_update(ctx, &r);
        break;
    case 'D':
        if (!ctx->in_tx)
        {
            reader_fail(ctx, true, "Delete received outside transaction");
            return false;
        }
        ok = handle_delete(ctx, &r);
        break;
    case 'T':
        if (!ctx->in_tx)
        {
            reader_fail(ctx, true, "Truncate received outside transaction");
            return false;
        }
        ok = handle_truncate(ctx, &r);
        break;
    case 'Y':
    {
        uint32_t typoid;
        const char *nsp;
        const char *typname;

        if (!read_u32(&r, &typoid) || !read_cstr(&r, &nsp) ||
            !read_cstr(&r, &typname) || r.pos != r.len)
        {
            reader_fail(ctx, true, "malformed Type message");
            return false;
        }
        break;
    }
    case 'O':
    {
        uint64_t origin_lsn;
        const char *origin;

        if (!read_u64(&r, &origin_lsn) || !read_cstr(&r, &origin) ||
            r.pos != r.len)
        {
            reader_fail(ctx, true, "malformed Origin message");
            return false;
        }
        break;
    }
    default:
        reader_fail(ctx, true,
                    "unsupported logical message type 0x%02x (streaming, "
                    "two-phase and logical messages are disabled)",
                    type);
        return false;
    }
    if (!ok && g_err[0] != '\0')
        reader_fail(ctx, true, "%s", g_err);
    return ok;
}

static bool handle_copy_data(ReaderCtx *ctx, const char *copybuf, int len)
{
    Reader r;
    uint8_t tag;

    r.data = (const uint8_t *)copybuf;
    r.len = (size_t)len;
    r.pos = 0;
    if (!read_u8(&r, &tag))
    {
        reader_fail(ctx, true, "empty CopyData message");
        return false;
    }
    if (tag == 'w')
    {
        uint64_t data_start;
        uint64_t wal_end;
        uint64_t send_time;

        if (!read_u64(&r, &data_start) || !read_u64(&r, &wal_end) ||
            !read_u64(&r, &send_time) || r.pos >= r.len)
        {
            reader_fail(ctx, true, "malformed XLogData message");
            return false;
        }
        (void)data_start;
        (void)wal_end;
        (void)send_time;
        return handle_logical_message(ctx, r.data + r.pos, r.len - r.pos);
    }
    else if (tag == 'k')
    {
        uint64_t wal_end;
        uint64_t send_time;
        uint8_t reply_requested;

        if (!read_u64(&r, &wal_end) || !read_u64(&r, &send_time) ||
            !read_u8(&r, &reply_requested) || r.pos != r.len)
        {
            reader_fail(ctx, true, "malformed keepalive message");
            return false;
        }
        (void)wal_end;
        (void)send_time;
        if (g_debug)
            g_dbg_types['k']++;
        if (reply_requested)
        {
            if (!send_status_update(ctx->repl,
                                    shared_get_end_lsn(ctx->shared)))
            {
                reader_fail(ctx, false, "%s", g_err);
                return false;
            }
            ctx->last_feedback_mono_ms = now_mono_ms();
        }
        return true;
    }
    reader_fail(ctx, true, "unsupported CopyData tag 0x%02x", tag);
    return false;
}

static bool writer_handle_begin(StreamCtx *ctx, uint64_t final_lsn)
{
    char errbuf[512];

    if (ctx->in_tx)
    {
        writer_fail(ctx, true,
                    "Begin received while writer transaction already open");
        return false;
    }
    ctx->in_tx = true;
    ctx->tx_final_lsn = final_lsn;
    ctx->tx_version = 0;
    ctx->tx_order = 0;
    ctx->tx_events = 0;
    if (!ctx->sql_tx_open)
    {
        PGresult *res = sql_exec(ctx->sql, "BEGIN", errbuf,
                                 sizeof(errbuf));

        if (res == NULL)
        {
            writer_fail(ctx, PQstatus(ctx->sql) == CONNECTION_OK,
                        "could not begin destination transaction: %s",
                        errbuf);
            return false;
        }
        PQclear(res);
        ctx->sql_tx_open = true;
        ctx->batch_start_mono_ms = now_mono_ms();
        ctx->batch_last_activity_mono_ms = ctx->batch_start_mono_ms;
        ctx->batch_tx_count = 0;
        ctx->batch_events = 0;
    }
    return true;
}

static bool writer_handle_event(StreamCtx *ctx, RelationDef *rel,
                                char **keys, char operation)
{
    if (!ctx->in_tx)
    {
        writer_fail(ctx, true, "event received outside transaction");
        return false;
    }
    if (keys == NULL)
    {
        writer_fail(ctx, true, "event is missing keys");
        return false;
    }
    return insert_event(ctx, rel, keys, operation);
}

static bool writer_handle_update(StreamCtx *ctx, RelationDef *rel,
                                 char **old_keys, char **new_keys)
{
    bool equal = true;

    if (!ctx->in_tx)
    {
        writer_fail(ctx, true, "Update received outside transaction");
        return false;
    }
    if (new_keys == NULL)
    {
        writer_fail(ctx, true, "Update is missing new keys");
        return false;
    }
    if (old_keys != NULL)
    {
        if (!compare_keys(ctx, rel, old_keys, new_keys, &equal))
            return false;
        if (!equal)
        {
            if (!insert_event(ctx, rel, old_keys, 'D'))
                return false;
            old_keys = NULL;
            if (!insert_event(ctx, rel, new_keys, 'I'))
                return false;
            new_keys = NULL;
        }
        else
        {
            if (!insert_event(ctx, rel, new_keys, 'U'))
                return false;
            new_keys = NULL;
            free(old_keys);
            old_keys = NULL;
        }
    }
    else
    {
        if (!insert_event(ctx, rel, new_keys, 'U'))
            return false;
        new_keys = NULL;
    }
    return true;
}

static bool flush_batch(StreamCtx *ctx)
{
    char errbuf[512];
    PGresult *res;
    int64_t flush_start = now_mono_ms();
    int64_t dbg_start = g_debug ? now_mono_ns() : 0;
    char startver[32];
    char endver[32];
    char commitbuf[32];
    char endbuf[32];
    char txcount[32];
    char evcount[32];

    if (!ctx->sql_tx_open)
        return true;
    if (ctx->batch_tx_count == 0)
        return true;
    if (!flush_pending_events(ctx))
        return false;
    if (ctx->pending_version > ctx->durable.last_applied_version)
    {
        snprintf(startver, sizeof(startver), "%" PRId64,
                 ctx->durable.last_applied_version + 1);
        snprintf(endver, sizeof(endver), "%" PRId64, ctx->pending_version);
        res = sql_exec_params(
            ctx->sql,
            "INSERT INTO _change_tracking.versions (version) "
            "SELECT pg_catalog.generate_series($1::bigint, $2::bigint)",
            2, (const Oid[]){OID_TEXT, OID_TEXT},
            (const char *const[]){startver, endver}, errbuf, sizeof(errbuf));
        if (res == NULL)
        {
            writer_fail(ctx, PQstatus(ctx->sql) == CONNECTION_OK,
                        "could not record batch versions: %s", errbuf);
            return false;
        }
        PQclear(res);
    }

    snprintf(endver, sizeof(endver), "%" PRId64, ctx->pending_version);
    res = sql_exec_params(
        ctx->sql,
        "UPDATE _change_tracking.state SET last_version = $1::bigint "
        "WHERE singleton AND last_version <= $1::bigint",
        1, (const Oid[]){OID_TEXT}, (const char *const[]){endver}, errbuf,
        sizeof(errbuf));
    if (res == NULL || strcmp(PQcmdTuples(res), "1") != 0)
    {
        if (res != NULL)
            PQclear(res);
        writer_fail(ctx, PQstatus(ctx->sql) == CONNECTION_OK,
                    "could not update state version: %s", errbuf);
        return false;
    }
    PQclear(res);

    format_lsn(ctx->pending_commit_lsn, commitbuf, sizeof(commitbuf));
    format_lsn(ctx->pending_end_lsn, endbuf, sizeof(endbuf));
    snprintf(endver, sizeof(endver), "%" PRId64, ctx->pending_version);
    snprintf(txcount, sizeof(txcount), "%" PRId64, ctx->batch_tx_count);
    snprintf(evcount, sizeof(evcount), "%" PRId64, ctx->batch_events);
    res = sql_exec_params(
        ctx->sql,
        "UPDATE _change_tracking.logical_state "
        "SET last_applied_version = $1::bigint, "
        "last_applied_commit_lsn = $2::pg_lsn, "
        "last_applied_end_lsn = $3::pg_lsn, "
        "applied_transactions = applied_transactions + $4::bigint, "
        "applied_events = applied_events + $5::bigint, "
        "updated_at = pg_catalog.clock_timestamp() "
        "WHERE singleton AND status = 'ready'",
        5, (const Oid[]){OID_TEXT, OID_TEXT, OID_TEXT, OID_TEXT, OID_TEXT},
        (const char *const[]){endver, commitbuf, endbuf, txcount, evcount},
        errbuf, sizeof(errbuf));
    if (res == NULL || strcmp(PQcmdTuples(res), "1") != 0)
    {
        if (res != NULL)
            PQclear(res);
        writer_fail(ctx, PQstatus(ctx->sql) == CONNECTION_OK,
                    "could not update logical progress: %s", errbuf);
        return false;
    }
    PQclear(res);

    if (getenv("PGCT_CONSUMER_TEST_CRASH") != NULL &&
        strcmp(getenv("PGCT_CONSUMER_TEST_CRASH"), "before-commit") == 0)
        _exit(77);
    res = sql_exec(ctx->sql, "COMMIT", errbuf, sizeof(errbuf));
    if (res == NULL)
    {
        writer_fail(ctx, false, "destination COMMIT failed: %s", errbuf);
        return false;
    }
    PQclear(res);
    if (getenv("PGCT_LOGICAL_DEBUG") != NULL)
        fprintf(stderr,
                "debug: committed batch tx=%" PRId64 " events=%" PRId64
                " batch_age_ms=%" PRId64 " commit_ms=%" PRId64
                " version=%" PRId64 "\n",
                ctx->batch_tx_count, ctx->batch_events,
                flush_start - ctx->batch_start_mono_ms,
                now_mono_ms() - flush_start, ctx->pending_version);
    if (getenv("PGCT_CONSUMER_TEST_CRASH") != NULL &&
        strcmp(getenv("PGCT_CONSUMER_TEST_CRASH"), "after-commit") == 0)
        _exit(77);
    ctx->sql_tx_open = false;
    ctx->durable.last_applied_version = ctx->pending_version;
    ctx->durable.last_applied_commit_lsn = ctx->pending_commit_lsn;
    ctx->durable.last_applied_end_lsn = ctx->pending_end_lsn;
    ctx->durable.applied_transactions += ctx->batch_tx_count;
    ctx->durable.applied_events += ctx->batch_events;
    ctx->batch_tx_count = 0;
    ctx->batch_events = 0;
    if (g_debug)
        g_dbg_flush_ns += now_mono_ns() - dbg_start;
    shared_update_durable(ctx->shared, ctx->durable.last_applied_version,
                          ctx->durable.last_applied_commit_lsn,
                          ctx->durable.last_applied_end_lsn);
    return true;
}

static bool maybe_flush_batch(StreamCtx *ctx, bool force)
{
    int64_t now;

    if (!ctx->sql_tx_open || ctx->in_tx || ctx->batch_tx_count == 0)
        return true;
    now = now_mono_ms();
    if (force || ctx->batch_tx_count >= BATCH_MAX_TX ||
        now - ctx->batch_last_activity_mono_ms >= BATCH_IDLE_MS)
        return flush_batch(ctx);
    return true;
}

static bool writer_handle_commit(StreamCtx *ctx, uint64_t commit_lsn,
                                 uint64_t end_lsn)
{
    bool large_tx;

    if (!ctx->in_tx)
    {
        writer_fail(ctx, true, "Commit received without an open transaction");
        return false;
    }
    if (commit_lsn != ctx->tx_final_lsn)
    {
        writer_fail(ctx, true, "Commit LSN differs from Begin final_lsn");
        return false;
    }
    if (commit_lsn <= ctx->pending_commit_lsn)
    {
        writer_fail(ctx,
                    true,
                    "new commit LSN is not greater than pending commit LSN");
        return false;
    }
    if (end_lsn > 0 && commit_lsn > end_lsn)
    {
        writer_fail(ctx, true, "Commit end_lsn is before commit_lsn");
        return false;
    }
    if (ctx->tx_events > 0 && ctx->tx_version == 0)
    {
        writer_fail(ctx, true,
                    "transaction has events but no allocated version");
        return false;
    }
    if (ctx->tx_version != 0 &&
        ctx->tx_version != (uint64_t)(ctx->pending_version + 1))
    {
        writer_fail(ctx, true,
                    "allocated version %" PRIu64 " does not follow pending "
                    "checkpoint %" PRId64,
                    ctx->tx_version, ctx->pending_version);
        return false;
    }
    ctx->pending_commit_lsn = commit_lsn;
    ctx->pending_end_lsn = end_lsn;
    if (ctx->tx_version != 0)
        ctx->pending_version = (int64_t)ctx->tx_version;
    ctx->batch_tx_count++;
    ctx->batch_events += ctx->tx_events;
    large_tx = ctx->tx_events >= BATCH_LARGE_EVENTS;
    ctx->in_tx = false;
    ctx->tx_version = 0;
    ctx->tx_events = 0;
    ctx->tx_order = 0;
    if (large_tx)
        return flush_batch(ctx);
    return maybe_flush_batch(ctx, false);
}

static void *writer_main(void *arg)
{
    StreamCtx *ctx = arg;
    bool stop = false;

    while (!stop)
    {
        Cmd cmd;
        int timeout_ms = -1;
        int rc;
        bool ok = true;

        if (ctx->sql_tx_open && !ctx->in_tx && ctx->batch_tx_count > 0)
        {
            int64_t elapsed =
                now_mono_ms() - ctx->batch_last_activity_mono_ms;
            int64_t rem = BATCH_IDLE_MS - elapsed;

            timeout_ms = rem > 0 ? (int)rem : 1;
        }
        rc = queue_pop(ctx->shared, &cmd, timeout_ms);
        if (rc < 0)
            break;
        if (rc == 0)
        {
            if (!maybe_flush_batch(ctx, false))
                break;
            continue;
        }
        ctx->batch_last_activity_mono_ms = now_mono_ms();
        switch (cmd.type)
        {
        case CMD_BEGIN:
            ok = writer_handle_begin(ctx, cmd.lsn);
            break;
        case CMD_EVENT:
            ok = writer_handle_event(ctx, cmd.rel, cmd.keys, cmd.operation);
            break;
        case CMD_UPDATE:
            ok = writer_handle_update(ctx, cmd.rel, cmd.old_keys, cmd.keys);
            break;
        case CMD_COMMIT:
            ok = writer_handle_commit(ctx, cmd.lsn, cmd.end_lsn);
            break;
        }
        if (!ok)
            break;
        pthread_mutex_lock(&ctx->shared->mu);
        stop = ctx->shared->stop || ctx->shared->error;
        pthread_mutex_unlock(&ctx->shared->mu);
    }

    if (ctx->sql_tx_open && ctx->sql != NULL &&
        PQstatus(ctx->sql) == CONNECTION_OK)
    {
        PGresult *rb = PQexec(ctx->sql, "ROLLBACK");

        if (rb != NULL)
            PQclear(rb);
        ctx->sql_tx_open = false;
    }
    {
        bool mark_invalid;
        char reason[1024];

        pthread_mutex_lock(&ctx->shared->mu);
        mark_invalid = ctx->shared->error && ctx->shared->mark_invalid;
        snprintf(reason, sizeof(reason), "%s", ctx->shared->error_msg);
        pthread_mutex_unlock(&ctx->shared->mu);
        if (mark_invalid)
            mark_state_invalid(ctx->sql, reason);
    }
    if (ctx->pending_events != NULL)
    {
        int i;

        for (i = 0; i < ctx->pending_event_count; i++)
            free_pending_event(&ctx->pending_events[i]);
        free(ctx->pending_events);
        ctx->pending_events = NULL;
        ctx->pending_event_count = 0;
    }
    return NULL;
}

static int run_stream(const Options *opts)
{
    StreamCtx writer;
    ReaderCtx reader;
    Shared shared;
    PGconn *repl = NULL;
    pthread_t writer_tid;
    bool writer_started = false;
    bool shared_initialized = false;
    bool started = false;
    int exit_code = 1;
    char errbuf[1024];
    char *system_id_text = NULL;
    uint32_t database_oid = UINT32_MAX;
    char *database_name = NULL;
    PGresult *res = NULL;
    SlotInfo *slot = NULL;
    char start_sql[512];

    memset(&writer, 0, sizeof(writer));
    memset(&reader, 0, sizeof(reader));
    memset(&shared, 0, sizeof(shared));
    writer.opts = opts;

    if (!valid_identifier(opts->slot) || !valid_identifier(opts->publication))
    {
        fprintf(stderr,
                "pgct_logical_consumer: slot and publication names must match "
                "[A-Za-z0-9_]+\n");
        return 1;
    }
    writer.sql = connect_database(opts->conninfo, false, errbuf, sizeof(errbuf));
    if (writer.sql == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: could not connect: %s\n", errbuf);
        return 1;
    }
    res = sql_exec(writer.sql,
                   "SET application_name = 'pgct_logical_consumer'; "
                   "SET client_min_messages = warning; "
                   "SET synchronous_commit = on",
                   errbuf, sizeof(errbuf));
    if (res == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: could not initialize SQL "
                        "connection: %s\n",
                errbuf);
        PQfinish(writer.sql);
        return 1;
    }
    PQclear(res);
    res = NULL;

    writer.rels = load_relations(writer.sql, &writer.nrels, errbuf,
                                 sizeof(errbuf));
    if (writer.rels == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
        PQfinish(writer.sql);
        return 1;
    }
    if (!load_durable_state(writer.sql, &writer.durable, errbuf,
                            sizeof(errbuf)))
    {
        fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
        free_relations(writer.rels, writer.nrels);
        PQfinish(writer.sql);
        return 1;
    }
    if (strcmp(writer.durable.status, "ready") != 0)
    {
        fprintf(stderr,
                "pgct_logical_consumer: logical state is invalid: %s; full "
                "reload required\n",
                writer.durable.invalid_reason != NULL
                    ? writer.durable.invalid_reason
                    : "unknown reason");
        goto cleanup;
    }
    if (strcmp(writer.durable.plugin, "pgoutput") != 0 ||
        strcmp(writer.durable.slot_name, opts->slot) != 0 ||
        strcmp(writer.durable.publication_name, opts->publication) != 0)
    {
        fprintf(stderr,
                "pgct_logical_consumer: persisted slot/publication/plugin "
                "identity does not match arguments\n");
        goto cleanup;
    }

    res = sql_exec(writer.sql,
                   "SELECT (SELECT system_identifier::text FROM pg_control_system()), "
                   "(SELECT oid::text FROM pg_database "
                   "WHERE datname = current_database()), current_database()",
                   errbuf, sizeof(errbuf));
    if (res == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
        goto cleanup;
    }
    system_id_text = result_get_copy(res, 0, 0);
    database_oid = parse_u32_text(PQgetvalue(res, 0, 1), "database oid");
    database_name = result_get_copy(res, 0, 2);
    PQclear(res);
    res = NULL;
    if (parse_i64_text(system_id_text, "system_identifier") !=
            writer.durable.system_identifier ||
        database_oid != writer.durable.database_oid ||
        strcmp(database_name, writer.durable.database_name) != 0)
    {
        fprintf(stderr,
                "pgct_logical_consumer: cluster or database identity does not "
                "match persisted logical state\n");
        goto cleanup;
    }
    if (writer.durable.consistent_point > writer.durable.last_applied_end_lsn ||
        writer.durable.last_applied_commit_lsn >
            writer.durable.last_applied_end_lsn ||
        writer.durable.last_applied_version < writer.durable.initial_version)
    {
        fprintf(stderr,
                "pgct_logical_consumer: persisted checkpoint LSN/version state "
                "is inconsistent\n");
        goto cleanup;
    }

    if (!validate_publication_and_catalog(writer.sql, opts->publication,
                                          writer.rels, writer.nrels, errbuf,
                                          sizeof(errbuf)))
    {
        fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
        goto cleanup;
    }

    res = sql_exec(writer.sql,
                   "SELECT s.last_version::text, "
                   "change_tracking.current_version()::text, "
                   "(SELECT max(base_version) FROM _change_tracking.relations r "
                   "JOIN _change_tracking.logical_relations lr "
                   "ON lr.tracking_id = r.tracking_id)::text, "
                   "(SELECT cleaned_through FROM _change_tracking.state)::text "
                   "FROM _change_tracking.state s",
                   errbuf, sizeof(errbuf));
    if (res == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
        goto cleanup;
    }
    {
        int64_t last_version =
            parse_i64_text(PQgetvalue(res, 0, 0), "state last_version");
        int64_t current_version =
            parse_i64_text(PQgetvalue(res, 0, 1), "current_version");
        int64_t max_base =
            parse_i64_text(PQgetvalue(res, 0, 2), "max base_version");
        int64_t cleaned =
            parse_i64_text(PQgetvalue(res, 0, 3), "cleaned_through");
        PQclear(res);
        res = NULL;
        if (last_version != writer.durable.last_applied_version ||
            current_version != writer.durable.last_applied_version ||
            writer.durable.last_applied_version < max_base ||
            writer.durable.last_applied_version < cleaned)
        {
            fprintf(stderr,
                    "pgct_logical_consumer: tracked version state %" PRId64
                    " is incompatible with persisted checkpoint %" PRId64
                    "; full reload required\n",
                    last_version, writer.durable.last_applied_version);
            goto cleanup;
        }
    }

    slot = get_slot_info(writer.sql, opts->slot, errbuf, sizeof(errbuf));
    if (slot == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
        goto cleanup;
    }
    if (!slot->exists)
    {
        fprintf(stderr,
                "pgct_logical_consumer: replication slot \"%s\" does not exist; "
                "saved checkpoint cannot be continued, perform a fresh load\n",
                opts->slot);
        goto cleanup;
    }
    if (slot->slot_type == NULL || strcmp(slot->slot_type, "logical") != 0 ||
        slot->plugin == NULL || strcmp(slot->plugin, "pgoutput") != 0 ||
        slot->database == NULL ||
        strcmp(slot->database, database_name) != 0)
    {
        fprintf(stderr,
                "pgct_logical_consumer: replication slot \"%s\" identity "
                "does not match persisted logical state\n",
                opts->slot);
        goto cleanup;
    }
    if (slot->active)
    {
        fprintf(stderr,
                "pgct_logical_consumer: replication slot \"%s\" is already "
                "active\n",
                opts->slot);
        goto cleanup;
    }
    if (slot->invalidation_reason != NULL ||
        (slot->wal_status != NULL && strcmp(slot->wal_status, "lost") == 0))
    {
        fprintf(stderr,
                "pgct_logical_consumer: replication slot \"%s\" is invalid "
                "(wal_status=%s, invalidation_reason=%s); full reload required\n",
                opts->slot,
                slot->wal_status != NULL ? slot->wal_status : "NULL",
                slot->invalidation_reason != NULL ? slot->invalidation_reason
                                                  : "NULL");
        goto cleanup;
    }
    if (slot->confirmed_flush_lsn != NULL)
    {
        uint64_t confirmed = parse_lsn(slot->confirmed_flush_lsn);

        if (confirmed == UINT64_MAX ||
            confirmed > writer.durable.last_applied_end_lsn)
        {
            fprintf(stderr,
                    "pgct_logical_consumer: slot confirmed_flush_lsn %s is "
                    "ahead of durable checkpoint; refusing to skip content\n",
                    slot->confirmed_flush_lsn);
            goto cleanup;
        }
    }
    if (slot->restart_lsn != NULL)
    {
        uint64_t restart = parse_lsn(slot->restart_lsn);

        if (restart == UINT64_MAX ||
            restart > writer.durable.last_applied_end_lsn)
        {
            fprintf(stderr,
                    "pgct_logical_consumer: slot restart_lsn %s is ahead of "
                    "durable checkpoint; refusing to continue\n",
                    slot->restart_lsn);
            goto cleanup;
        }
    }
    free_slot_info(slot);
    slot = NULL;

    repl = connect_database(opts->conninfo, true, errbuf, sizeof(errbuf));
    if (repl == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: could not connect replication "
                        "connection: %s\n",
                errbuf);
        goto cleanup;
    }
    snprintf(start_sql, sizeof(start_sql),
             "START_REPLICATION SLOT \"%s\" LOGICAL 0/0 "
             "(proto_version '1', publication_names '\"%s\"')",
             opts->slot, opts->publication);
    res = PQexec(repl, start_sql);
    if (res == NULL || PQresultStatus(res) != PGRES_COPY_BOTH)
    {
        copy_pg_result_error(res, repl, errbuf, sizeof(errbuf));
        fprintf(stderr, "pgct_logical_consumer: could not start replication: "
                        "%s\n",
                errbuf);
        if (res != NULL)
            PQclear(res);
        res = NULL;
        goto cleanup;
    }
    PQclear(res);
    res = NULL;
    started = true;

    writer.pending_version = writer.durable.last_applied_version;
    writer.pending_commit_lsn = writer.durable.last_applied_commit_lsn;
    writer.pending_end_lsn = writer.durable.last_applied_end_lsn;
    writer.shared = &shared;
    reader.repl = repl;
    reader.rels = writer.rels;
    reader.nrels = writer.nrels;
    reader.shared = &shared;
    reader.last_feedback_mono_ms = now_mono_ms();

    shared_init(&shared);
    shared_initialized = true;
    shared.durable_version = writer.durable.last_applied_version;
    shared.durable_commit_lsn = writer.durable.last_applied_commit_lsn;
    shared.durable_end_lsn = writer.durable.last_applied_end_lsn;

    if (!send_status_update(repl, writer.durable.last_applied_end_lsn))
    {
        fprintf(stderr, "pgct_logical_consumer: %s\n", g_err);
        goto cleanup;
    }
    {
        char lsnbuf[32];

        format_lsn(writer.durable.last_applied_end_lsn, lsnbuf, sizeof(lsnbuf));
        fprintf(stderr,
                "pgct_logical_consumer: streaming slot=%s publication=%s "
                "checkpoint=%" PRId64 " end_lsn=%s\n",
                opts->slot, opts->publication,
                writer.durable.last_applied_version, lsnbuf);
    }

    if (pthread_create(&writer_tid, NULL, writer_main, &writer) != 0)
    {
        fprintf(stderr, "pgct_logical_consumer: could not start writer "
                        "thread\n");
        shared_set_error(&shared, false, "could not start writer thread");
        goto cleanup;
    }
    writer_started = true;

    while (!g_signal_stop)
    {
        struct pollfd pfds[2];
        int pr;
        int repl_fd = PQsocket(repl);
        bool stopping;

        if (repl_fd < 0)
        {
            reader_fail(&reader, false, "replication socket is closed");
            break;
        }
        pfds[0].fd = repl_fd;
        pfds[0].events = POLLIN;
        pfds[0].revents = 0;
        pfds[1].fd = shared.wake_read;
        pfds[1].events = POLLIN;
        pfds[1].revents = 0;
        pr = poll(pfds, 2, 1000);
        if (pr < 0)
        {
            if (errno == EINTR)
                continue;
            reader_fail(&reader, false, "poll failed: %s", strerror(errno));
            break;
        }
        if (pfds[1].revents & POLLIN)
        {
            char drain[256];

            while (read(shared.wake_read, drain, sizeof(drain)) > 0)
                ;
            if (!send_status_update(repl, shared_get_end_lsn(&shared)))
            {
                reader_fail(&reader, false, "%s", g_err);
                break;
            }
            reader.last_feedback_mono_ms = now_mono_ms();
        }
        if (pfds[0].revents & POLLIN)
        {
            if (!PQconsumeInput(repl))
            {
                reader_fail(&reader, false, "replication input failed: %s",
                            PQerrorMessage(repl));
                break;
            }
            for (;;)
            {
                char *copybuf = NULL;
                int n = PQgetCopyData(repl, &copybuf, 1);

                if (n == 0)
                    break;
                if (n == -1)
                {
                    reader_fail(&reader, false,
                                "replication stream ended by server");
                    break;
                }
                if (n == -2)
                {
                    reader_fail(&reader, false, "replication data error: %s",
                                PQerrorMessage(repl));
                    break;
                }
                {
                    int64_t ns0 = g_debug ? now_mono_ns() : 0;
                    bool ok = handle_copy_data(&reader, copybuf, n);

                    if (g_debug)
                    {
                        g_dbg_msg_ns += now_mono_ns() - ns0;
                        g_dbg_msgs++;
                    }
                    PQfreemem(copybuf);
                    if (!ok)
                        break;
                }
            }
            if (shared_is_stopping(&shared))
                break;
        }
        if (pr == 0 ||
            now_mono_ms() - reader.last_feedback_mono_ms >= 1000)
        {
            if (!send_status_update(repl, shared_get_end_lsn(&shared)))
            {
                reader_fail(&reader, false, "%s", g_err);
                break;
            }
            reader.last_feedback_mono_ms = now_mono_ms();
        }
        pthread_mutex_lock(&shared.mu);
        stopping = shared.stop || shared.error;
        pthread_mutex_unlock(&shared.mu);
        if (stopping)
            break;
    }

    if (g_signal_stop)
        shared_request_stop(&shared);
    else
    {
        pthread_mutex_lock(&shared.mu);
        if (!shared.error)
            shared.stop = true;
        pthread_cond_broadcast(&shared.not_empty);
        pthread_cond_broadcast(&shared.not_full);
        pthread_mutex_unlock(&shared.mu);
        shared_notify(&shared);
    }
    if (writer_started)
    {
        pthread_join(writer_tid, NULL);
        writer_started = false;
    }
    if (shared.error)
        fprintf(stderr, "pgct_logical_consumer: %s\n", shared.error_msg);
    if (g_debug)
        fprintf(stderr,
                "debug: summary msgs=%" PRId64 " msg_ms=%.3f flush_ms=%.3f "
                "events_fn_ms=%.3f insert_ms=%.3f types=B:%" PRId64
                " C:%" PRId64 " I:%" PRId64 " U:%" PRId64 " D:%" PRId64
                " R:%" PRId64 " Y:%" PRId64 " O:%" PRId64 " k:%" PRId64 "\n",
                g_dbg_msgs, g_dbg_msg_ns / 1e6, g_dbg_flush_ns / 1e6,
                g_dbg_events_fn_ns / 1e6, g_dbg_insert_ns / 1e6,
                g_dbg_types['B'], g_dbg_types['C'], g_dbg_types['I'],
                g_dbg_types['U'], g_dbg_types['D'], g_dbg_types['R'],
                g_dbg_types['Y'], g_dbg_types['O'], g_dbg_types['k']);
    exit_code = shared.error ? 1 : 0;

cleanup:
    if (writer_started)
    {
        shared_request_stop(&shared);
        pthread_join(writer_tid, NULL);
    }
    if (!started)
        exit_code = 1;
    if (res != NULL)
        PQclear(res);
    free(slot);
    free(system_id_text);
    free(database_name);
    if (repl != NULL)
        PQfinish(repl);
    if (writer.sql != NULL)
        PQfinish(writer.sql);
    if (writer.rels != NULL)
        free_relations(writer.rels, writer.nrels);
    free_durable_state(&writer.durable);
    if (shared_initialized)
        shared_cleanup_queue(&shared);
    return exit_code;
}

static char *read_load_file(const char *path, char *errbuf, size_t errsize)
{
    FILE *file = fopen(path, "rb");
    long size;
    char *buffer;
    size_t got;

    if (file == NULL)
    {
        snprintf(errbuf, errsize, "could not open load SQL file \"%s\": %s",
                 path, strerror(errno));
        return NULL;
    }
    if (fseek(file, 0, SEEK_END) != 0)
    {
        snprintf(errbuf, errsize, "could not seek load SQL file \"%s\"", path);
        fclose(file);
        return NULL;
    }
    size = ftell(file);
    if (size < 0)
    {
        snprintf(errbuf, errsize, "could not size load SQL file \"%s\"", path);
        fclose(file);
        return NULL;
    }
    rewind(file);
    buffer = xmalloc((size_t)size + 1);
    got = fread(buffer, 1, (size_t)size, file);
    if (got != (size_t)size || ferror(file))
    {
        snprintf(errbuf, errsize, "could not read load SQL file \"%s\"", path);
        free(buffer);
        fclose(file);
        return NULL;
    }
    buffer[size] = '\0';
    fclose(file);
    return buffer;
}

static int run_bootstrap(const Options *opts)
{
    char errbuf[1024];
    char *load_sql = NULL;
    PGconn *sql = NULL;
    PGconn *repl = NULL;
    PGresult *res = NULL;
    SlotInfo *slot = NULL;
    RelationDef *rels = NULL;
    int nrels = 0;
    bool slot_created = false;
    bool in_tx = false;
    char *system_id_text = NULL;
    uint32_t database_oid = UINT32_MAX;
    char *database_name = NULL;
    char *consistent_point_text = NULL;
    char *snapshot_name = NULL;
    uint64_t consistent_point = UINT64_MAX;
    int64_t initial_version = INT64_MIN;
    char *generation = NULL;
    int exit_code = 1;

    if (!valid_identifier(opts->slot) || !valid_identifier(opts->publication))
    {
        fprintf(stderr,
                "pgct_logical_consumer: slot and publication names must match "
                "[A-Za-z0-9_]+\n");
        return 1;
    }
    load_sql = read_load_file(opts->load_sql_path, errbuf, sizeof(errbuf));
    if (load_sql == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
        return 1;
    }
    sql = connect_database(opts->conninfo, false, errbuf, sizeof(errbuf));
    if (sql == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: could not connect: %s\n", errbuf);
        free(load_sql);
        return 1;
    }
    res = PQexec(sql, "SET application_name = 'pgct_logical_consumer'; "
                      "SET client_min_messages = warning");
    if (res == NULL || PQresultStatus(res) != PGRES_COMMAND_OK)
    {
        copy_pg_result_error(res, sql, errbuf, sizeof(errbuf));
        fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
        if (res != NULL)
            PQclear(res);
        PQfinish(sql);
        free(load_sql);
        return 1;
    }
    PQclear(res);
    res = NULL;

    res = sql_exec(sql, "SELECT count(*)::text FROM _change_tracking.logical_state",
                   errbuf, sizeof(errbuf));
    if (res == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
        goto fail;
    }
    if (strcmp(PQgetvalue(res, 0, 0), "0") != 0)
    {
        fprintf(stderr,
                "pgct_logical_consumer: logical state already exists; refusing "
                "to rebuild checkpoint\n");
        PQclear(res);
        res = NULL;
        goto fail;
    }
    PQclear(res);
    res = NULL;

    slot = get_slot_info(sql, opts->slot, errbuf, sizeof(errbuf));
    if (slot == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
        goto fail;
    }
    if (slot->exists)
    {
        fprintf(stderr,
                "pgct_logical_consumer: replication slot \"%s\" already "
                "exists; refusing to adopt or delete it\n",
                opts->slot);
        goto fail;
    }
    free_slot_info(slot);
    slot = NULL;

    rels = load_relations(sql, &nrels, errbuf, sizeof(errbuf));
    if (rels == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
        goto fail;
    }
    if (!validate_publication_and_catalog(sql, opts->publication, rels, nrels,
                                          errbuf, sizeof(errbuf)))
    {
        fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
        goto fail;
    }

    res = sql_exec(sql,
                   "SELECT (SELECT system_identifier::text FROM pg_control_system()), "
                   "(SELECT oid::text FROM pg_database "
                   "WHERE datname = current_database()), current_database()",
                   errbuf, sizeof(errbuf));
    if (res == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
        goto fail;
    }
    system_id_text = result_get_copy(res, 0, 0);
    database_oid = parse_u32_text(PQgetvalue(res, 0, 1), "database oid");
    database_name = result_get_copy(res, 0, 2);
    PQclear(res);
    res = NULL;

    repl = connect_database(opts->conninfo, true, errbuf, sizeof(errbuf));
    if (repl == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: could not connect replication "
                        "connection: %s\n",
                errbuf);
        goto fail;
    }
    {
        char create_sql[256];

        snprintf(create_sql, sizeof(create_sql),
                 "CREATE_REPLICATION_SLOT \"%s\" LOGICAL pgoutput "
                 "EXPORT_SNAPSHOT",
                 opts->slot);
        res = PQexec(repl, create_sql);
        if (res == NULL || PQresultStatus(res) != PGRES_TUPLES_OK ||
            PQntuples(res) != 1)
        {
            copy_pg_result_error(res, repl, errbuf, sizeof(errbuf));
            fprintf(stderr,
                    "pgct_logical_consumer: could not create replication slot: "
                    "%s\n",
                    errbuf);
            if (res != NULL)
                PQclear(res);
            res = NULL;
            goto fail;
        }
        slot_created = true;
        if (strcmp(PQgetvalue(res, 0, 0), opts->slot) != 0 ||
            strcmp(PQgetvalue(res, 0, 3), "pgoutput") != 0)
        {
            fprintf(stderr,
                    "pgct_logical_consumer: unexpected CREATE_REPLICATION_SLOT "
                    "result\n");
            PQclear(res);
            res = NULL;
            goto fail;
        }
        consistent_point_text = result_get_copy(res, 0, 1);
        snapshot_name = result_get_copy(res, 0, 2);
        PQclear(res);
        res = NULL;
        if (consistent_point_text == NULL || snapshot_name == NULL)
        {
            fprintf(stderr,
                    "pgct_logical_consumer: CREATE_REPLICATION_SLOT did not "
                    "return consistent_point/snapshot_name\n");
            goto fail;
        }
        consistent_point = parse_lsn(consistent_point_text);
        if (consistent_point == UINT64_MAX)
        {
            fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
            goto fail;
        }
    }

    /* The replication connection stays idle while the snapshot is imported. */
    res = sql_exec(sql, "BEGIN ISOLATION LEVEL REPEATABLE READ", errbuf,
                   sizeof(errbuf));
    if (res == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
        goto fail;
    }
    PQclear(res);
    res = NULL;
    in_tx = true;
    {
        char *literal = PQescapeLiteral(sql, snapshot_name, strlen(snapshot_name));
        char set_sql[512];

        if (literal == NULL)
        {
            snprintf(errbuf, sizeof(errbuf), "%s", PQerrorMessage(sql));
            fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
            goto fail;
        }
        snprintf(set_sql, sizeof(set_sql), "SET TRANSACTION SNAPSHOT %s",
                 literal);
        PQfreemem(literal);
        res = sql_exec(sql, set_sql, errbuf, sizeof(errbuf));
        if (res == NULL)
        {
            fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
            goto fail;
        }
        PQclear(res);
        res = NULL;
    }

    res = PQexec(sql, load_sql);
    if (res == NULL ||
        (PQresultStatus(res) != PGRES_COMMAND_OK &&
         PQresultStatus(res) != PGRES_TUPLES_OK))
    {
        copy_pg_result_error(res, sql, errbuf, sizeof(errbuf));
        fprintf(stderr, "pgct_logical_consumer: initial load failed: %s\n",
                errbuf);
        if (res != NULL)
            PQclear(res);
        res = NULL;
        goto fail;
    }
    PQclear(res);
    res = NULL;

    res = sql_exec(sql,
                   "SELECT last_version::text, "
                   "change_tracking.current_version()::text "
                   "FROM _change_tracking.state",
                   errbuf, sizeof(errbuf));
    if (res == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
        goto fail;
    }
    initial_version = parse_i64_text(PQgetvalue(res, 0, 0), "initial version");
    if (initial_version == INT64_MIN ||
        initial_version !=
            parse_i64_text(PQgetvalue(res, 0, 1), "current version"))
    {
        fprintf(stderr,
                "pgct_logical_consumer: initial version is inconsistent with "
                "current_version()\n");
        PQclear(res);
        res = NULL;
        goto fail;
    }
    PQclear(res);
    res = NULL;

    res = sql_exec(sql, "SELECT gen_random_uuid()::text", errbuf,
                   sizeof(errbuf));
    if (res == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
        goto fail;
    }
    generation = result_get_copy(res, 0, 0);
    PQclear(res);
    res = NULL;
    {
        char versionbuf[32];
        Oid types[9] = {OID_TEXT, OID_TEXT, OID_TEXT, OID_TEXT, OID_TEXT,
                        OID_TEXT, OID_TEXT, OID_TEXT, OID_TEXT};
        const char *values[9];

        snprintf(versionbuf, sizeof(versionbuf), "%" PRId64, initial_version);
        values[0] = generation;
        values[1] = system_id_text;
        snprintf(errbuf, sizeof(errbuf), "%u", database_oid);
        values[2] = xstrdup(errbuf);
        values[3] = database_name;
        values[4] = opts->slot;
        values[5] = opts->publication;
        values[6] = "pgoutput";
        values[7] = consistent_point_text;
        values[8] = versionbuf;
        res = sql_exec_params(
            sql,
            "INSERT INTO _change_tracking.logical_state "
            "(generation, system_identifier, database_oid, database_name, "
            "slot_name, publication_name, plugin, consistent_point, "
            "initial_version, last_applied_version, last_applied_commit_lsn, "
            "last_applied_end_lsn, applied_transactions, applied_events, "
            "status) VALUES ($1::uuid, $2::bigint, $3::oid, $4, $5, $6, "
            "$7::name, $8::pg_lsn, $9::bigint, $9::bigint, $8::pg_lsn, "
            "$8::pg_lsn, 0, 0, 'ready')",
            9, types, values, errbuf, sizeof(errbuf));
        free((char *)values[2]);
        if (res == NULL)
        {
            fprintf(stderr,
                    "pgct_logical_consumer: could not persist logical state: "
                    "%s\n",
                    errbuf);
            goto fail;
        }
        PQclear(res);
        res = NULL;
    }

    res = sql_exec(sql, "COMMIT", errbuf, sizeof(errbuf));
    if (res == NULL)
    {
        fprintf(stderr, "pgct_logical_consumer: %s\n", errbuf);
        goto fail;
    }
    PQclear(res);
    res = NULL;
    in_tx = false;
    slot_created = false;
    exit_code = 0;
    fprintf(stderr,
            "pgct_logical_consumer: bootstrap complete slot=%s "
            "consistent_point=%s initial_version=%" PRId64 "\n",
            opts->slot, consistent_point_text, initial_version);

fail:
    if (in_tx && sql != NULL && PQstatus(sql) == CONNECTION_OK)
    {
        PGresult *rb = PQexec(sql, "ROLLBACK");

        if (rb != NULL)
            PQclear(rb);
    }
    if (res != NULL)
        PQclear(res);
    if (repl != NULL)
    {
        PQfinish(repl);
        repl = NULL;
    }
    if (slot_created && sql != NULL && PQstatus(sql) == CONNECTION_OK)
    {
        Oid types[1] = {OID_TEXT};
        const char *values[1] = {opts->slot};
        PGresult *drop_res = PQexecParams(
            sql, "SELECT pg_drop_replication_slot($1)", 1, types, values, NULL,
            NULL, 0);

        if (drop_res == NULL || PQresultStatus(drop_res) != PGRES_TUPLES_OK)
            fprintf(stderr,
                    "pgct_logical_consumer: warning: could not drop own "
                    "incomplete slot \"%s\"\n",
                    opts->slot);
        if (drop_res != NULL)
            PQclear(drop_res);
    }
    if (sql != NULL)
        PQfinish(sql);
    free_relations(rels, nrels);
    free_slot_info(slot);
    free(system_id_text);
    free(database_name);
    free(consistent_point_text);
    free(snapshot_name);
    free(generation);
    free(load_sql);
    return exit_code;
}

static void usage(FILE *stream)
{
    fprintf(stream,
            "usage:\n"
            "  pgct_logical_consumer bootstrap --conninfo STR --slot NAME "
            "--publication NAME --load-sql FILE\n"
            "  pgct_logical_consumer stream --conninfo STR --slot NAME "
            "--publication NAME\n");
}

int main(int argc, char **argv)
{
    Options opts;
    int i;
    struct sigaction sa;

    memset(&opts, 0, sizeof(opts));
    if (argc < 2)
    {
        usage(stderr);
        return 2;
    }
    opts.mode = argv[1];
    for (i = 2; i < argc; i++)
    {
        if (strcmp(argv[i], "--conninfo") == 0 && i + 1 < argc)
            opts.conninfo = argv[++i];
        else if (strcmp(argv[i], "--slot") == 0 && i + 1 < argc)
            opts.slot = argv[++i];
        else if (strcmp(argv[i], "--publication") == 0 && i + 1 < argc)
            opts.publication = argv[++i];
        else if (strcmp(argv[i], "--load-sql") == 0 && i + 1 < argc)
            opts.load_sql_path = argv[++i];
        else
        {
            usage(stderr);
            return 2;
        }
    }
    if (opts.conninfo == NULL || opts.slot == NULL || opts.publication == NULL ||
        (strcmp(opts.mode, "bootstrap") != 0 &&
         strcmp(opts.mode, "stream") != 0))
    {
        usage(stderr);
        return 2;
    }
    if (strcmp(opts.mode, "bootstrap") == 0 && opts.load_sql_path == NULL)
    {
        usage(stderr);
        return 2;
    }
    g_debug = getenv("PGCT_LOGICAL_DEBUG") != NULL;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = signal_handler;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    g_signal_stop = 0;

    if (strcmp(opts.mode, "bootstrap") == 0)
        return run_bootstrap(&opts);
    return run_stream(&opts);
}
