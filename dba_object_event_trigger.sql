/*
================================================================================
  pg_dba_objects — DDL tracker for PostgreSQL
================================================================================
  Mimics Oracle's DBA_OBJECTS: an in-database, queryable catalog of every
  table / view / index / sequence / function / procedure / type / schema /
  trigger / policy / statistics / foreign table / extension, PLUS a full
  audit history of every DDL command that touched them.

  What this script installs in schema `dba_objects_pg`:
    * dba_objects_tracker  — current state (one row per live object)
    * dba_objects_history  — append-only audit of every DDL event, including
                             the SQL text, actor, session, txn id, timestamp
    * dba_objects          — convenience view over the tracker (Oracle-like)
    * dba_objects_changes  — convenience view over the history
    * track_ddl_operations()        — ddl_command_end event trigger fn
    * track_ddl_drops()             — sql_drop event trigger fn
    * record_ddl_start()            — ddl_command_start event trigger fn
    * populate_existing_objects()   — seeds the tracker from catalog

  Install (as a role with event-trigger privilege, normally a superuser):

      psql -f dba_object_event_trigger.sql
      SELECT dba_objects_pg.populate_existing_objects(true);

  NOTE on managed Postgres (Aiven, RDS, Cloud SQL, …):
    CREATE EVENT TRIGGER requires superuser. Some providers (Aiven) do not
    grant superuser to the admin role and do not expose a workaround via
    their extras extension — the trigger half of this script will fail with
    'permission denied to create event trigger'. In that case the tracker /
    history tables + the populate_existing_objects() seed function still
    install and can be refreshed on a schedule as a degraded mode.
================================================================================
*/

DROP SCHEMA IF EXISTS dba_objects_pg CASCADE;
CREATE SCHEMA dba_objects_pg;
SET search_path = dba_objects_pg, public;

-- ---------------------------------------------------------------------------
-- Current-state table (one row per object)
-- ---------------------------------------------------------------------------
CREATE TABLE dba_objects_tracker (
    object_id        bigserial PRIMARY KEY,
    schema_name      text NOT NULL,
    object_name      text NOT NULL,
    object_type      text NOT NULL,
    object_identity  text,
    object_oid       oid,
    status           text DEFAULT 'VALID',
    created_date     timestamptz DEFAULT CURRENT_TIMESTAMP,
    last_ddl_time    timestamptz DEFAULT CURRENT_TIMESTAMP,
    ddl_operation    text,
    last_actor       text,
    last_command     text
);

CREATE UNIQUE INDEX idx_dba_objects_tracker_unique
    ON dba_objects_tracker (schema_name, object_name, object_type)
    NULLS NOT DISTINCT;
CREATE INDEX idx_dba_objects_tracker_oid    ON dba_objects_tracker (object_oid);
CREATE INDEX idx_dba_objects_tracker_schema ON dba_objects_tracker (schema_name);
CREATE INDEX idx_dba_objects_tracker_name   ON dba_objects_tracker (object_name);
CREATE INDEX idx_dba_objects_tracker_type   ON dba_objects_tracker (object_type);

-- ---------------------------------------------------------------------------
-- Append-only history (every DDL event ever captured)
-- ---------------------------------------------------------------------------
CREATE TABLE dba_objects_history (
    event_id         bigserial PRIMARY KEY,
    event_time       timestamptz NOT NULL DEFAULT clock_timestamp(),     -- wall-clock, advances per insert
    statement_time   timestamptz NOT NULL DEFAULT statement_timestamp(), -- start-of-statement, shared by all rows from one DDL
    command_id       uuid        NOT NULL,                               -- groups every row produced by one DDL
    event_type       text        NOT NULL,              -- ddl_command_end | sql_drop | ddl_command_start
    command_tag      text        NOT NULL,              -- e.g. CREATE TABLE
    schema_name      text,
    object_name      text,
    object_type      text,
    object_identity  text,
    object_oid       oid,
    in_extension     boolean,
    command_text     text,                               -- the actual SQL that was run (via current_query())
    current_user_    text        NOT NULL DEFAULT CURRENT_USER,
    session_user_    text        NOT NULL DEFAULT SESSION_USER,
    database_name    text        NOT NULL DEFAULT CURRENT_DATABASE(),
    application_name text,
    client_addr      inet,
    backend_pid      integer     NOT NULL DEFAULT pg_backend_pid(),
    transaction_id   bigint      NOT NULL DEFAULT txid_current()
);

CREATE INDEX idx_dba_history_time    ON dba_objects_history (event_time DESC);
CREATE INDEX idx_dba_history_stmt    ON dba_objects_history (statement_time DESC);
CREATE INDEX idx_dba_history_cmd     ON dba_objects_history (command_id);
CREATE INDEX idx_dba_history_schema  ON dba_objects_history (schema_name);
CREATE INDEX idx_dba_history_name    ON dba_objects_history (object_name);
CREATE INDEX idx_dba_history_tag     ON dba_objects_history (command_tag);
CREATE INDEX idx_dba_history_txn     ON dba_objects_history (transaction_id);

-- ---------------------------------------------------------------------------
-- Helper: pull the current SQL text + session attribution
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION dba_objects_pg._current_sql()
RETURNS text LANGUAGE sql STABLE AS $$
    -- current_query() returns the full top-level statement, including any
    -- multi-statement batch. Truncate to a sane bound so we don't blow up
    -- the audit table on gigantic migrations.
    SELECT left(current_query(), 16384);
$$;

CREATE OR REPLACE FUNCTION dba_objects_pg._client_addr()
RETURNS inet LANGUAGE sql STABLE AS $$
    SELECT inet_client_addr();
$$;

CREATE OR REPLACE FUNCTION dba_objects_pg._application_name()
RETURNS text LANGUAGE sql STABLE AS $$
    SELECT current_setting('application_name', true);
$$;

-- ---------------------------------------------------------------------------
-- Session-scoped buffer so ddl_command_start can hand the raw SQL text to
-- the matching ddl_command_end / sql_drop event (useful when a single
-- command produces several ddl rows — we want the same text on all).
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION dba_objects_pg.record_ddl_start()
RETURNS event_trigger AS $$
BEGIN
    -- Fresh command_id per DDL — groups all history rows produced by this
    -- one statement (table + implicit sequence + implicit index → 3 rows,
    -- 1 command_id). Transaction-local so it resets each DDL.
    PERFORM set_config('dba_objects_pg.cmd_id',   gen_random_uuid()::text,       true);
    PERFORM set_config('dba_objects_pg.cmd_text', dba_objects_pg._current_sql(), true);
    PERFORM set_config('dba_objects_pg.cmd_tag',  TG_TAG,                        true);
END;
$$ LANGUAGE plpgsql
   SECURITY DEFINER
   SET search_path = dba_objects_pg, pg_catalog;

CREATE OR REPLACE FUNCTION dba_objects_pg._buffered_sql()
RETURNS text LANGUAGE sql STABLE AS $$
    SELECT COALESCE(
        NULLIF(current_setting('dba_objects_pg.cmd_text', true), ''),
        dba_objects_pg._current_sql()
    );
$$;

CREATE OR REPLACE FUNCTION dba_objects_pg._buffered_cmd_id()
RETURNS uuid LANGUAGE sql VOLATILE AS $$
    -- Read the UUID planted by record_ddl_start(). If it's missing (edge
    -- paths where ddl_command_end fires without a prior start), mint a
    -- fresh one so every row is still groupable to itself.
    SELECT COALESCE(
        NULLIF(current_setting('dba_objects_pg.cmd_id', true), '')::uuid,
        gen_random_uuid()
    );
$$;

-- ---------------------------------------------------------------------------
-- ddl_command_end: inserts/updates the tracker and writes a history row
-- for every object emitted by pg_event_trigger_ddl_commands().
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION dba_objects_pg.track_ddl_operations()
RETURNS event_trigger AS $$
DECLARE
    obj          RECORD;
    v_schema     text;
    v_name       text;
    v_type       text;
    v_relkind    "char";
    v_ispart     boolean;
    v_sql        text := dba_objects_pg._buffered_sql();
    v_app        text := dba_objects_pg._application_name();
    v_ip         inet := dba_objects_pg._client_addr();
    v_cmd        uuid := dba_objects_pg._buffered_cmd_id();
BEGIN
    FOR obj IN
        SELECT classid, objid, objsubid, command_tag, object_type,
               schema_name, object_identity, in_extension
        FROM pg_event_trigger_ddl_commands()
    LOOP
        -- Oracle-style distinction for tables: partitioned tables and
        -- partitions get their own object_type. We only need to look up
        -- pg_class when the engine reported object_type='table'.
        v_type := upper(obj.object_type);
        IF v_type = 'TABLE' THEN
            SELECT c.relkind, c.relispartition INTO v_relkind, v_ispart
              FROM pg_catalog.pg_class c WHERE c.oid = obj.objid;
            v_type := CASE
                WHEN v_relkind = 'p'          THEN 'PARTITIONED TABLE'
                WHEN COALESCE(v_ispart,false) THEN 'PARTITION'
                ELSE                               'TABLE'
            END;
        END IF;
        -- Derive a display name independent of schema qualification.
        -- For functions / procedures, keep the argument signature part.
        v_name := CASE array_length(string_to_array(obj.object_identity, '.'), 1)
            WHEN 1 THEN obj.object_identity
            WHEN 2 THEN (string_to_array(obj.object_identity, '.'))[2]
            ELSE
                CASE
                    WHEN obj.object_type IN ('function', 'procedure', 'aggregate')
                    THEN array_to_string((string_to_array(obj.object_identity, '.'))[2:], '.')
                    ELSE obj.object_identity
                END
        END;

        v_schema := CASE
            WHEN TG_TAG IN ('CREATE SCHEMA', 'ALTER SCHEMA') THEN obj.object_identity
            ELSE COALESCE(NULLIF(obj.schema_name, ''), 'public')
        END;

        -- Always write an audit row first, so we never lose history even
        -- if the tracker upsert logic gets confused.
        INSERT INTO dba_objects_pg.dba_objects_history (
            command_id, event_type, command_tag, schema_name, object_name, object_type,
            object_identity, object_oid, in_extension, command_text,
            application_name, client_addr
        ) VALUES (
            v_cmd, 'ddl_command_end', TG_TAG, v_schema, v_name, v_type,
            obj.object_identity, obj.objid, obj.in_extension, v_sql,
            v_app, v_ip
        );

        -- Skip tracker maintenance for extension-owned objects — they're
        -- noisy and not user-managed.
        IF obj.in_extension THEN
            CONTINUE;
        END IF;

        INSERT INTO dba_objects_pg.dba_objects_tracker (
            schema_name, object_name, object_type, object_identity, object_oid,
            status, created_date, last_ddl_time, ddl_operation,
            last_actor, last_command
        ) VALUES (
            v_schema, v_name, v_type, obj.object_identity, obj.objid,
            'VALID', clock_timestamp(), clock_timestamp(), TG_TAG,
            CURRENT_USER, v_sql
        )
        ON CONFLICT (schema_name, object_name, object_type)
        DO UPDATE SET
            object_identity = EXCLUDED.object_identity,
            object_oid      = EXCLUDED.object_oid,
            last_ddl_time   = clock_timestamp(),   -- per-statement, not txn-start, so 100 DDLs in one BEGIN get 100 distinct timestamps
            ddl_operation   = TG_TAG,
            last_actor      = CURRENT_USER,
            last_command    = EXCLUDED.last_command,
            status          = 'VALID';
            -- NOTE: created_date is intentionally NOT reset on upsert,
            -- so CREATE OR REPLACE keeps the original creation timestamp.

        -- RENAME cleanup: if this object's oid is also present under a
        -- different (schema, name), that other row is the pre-rename
        -- entry — remove it so we don't leave a ghost.
        DELETE FROM dba_objects_pg.dba_objects_tracker t
         WHERE t.object_oid  = obj.objid
           AND t.object_type = v_type
           AND (t.schema_name, t.object_name) IS DISTINCT FROM (v_schema, v_name);
    END LOOP;
END;
$$ LANGUAGE plpgsql
   SECURITY DEFINER
   SET search_path = dba_objects_pg, pg_catalog;

-- ---------------------------------------------------------------------------
-- sql_drop: writes history, flips the tracker row to INVALID
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION dba_objects_pg.track_ddl_drops()
RETURNS event_trigger AS $$
DECLARE
    obj      RECORD;
    v_sql    text := dba_objects_pg._buffered_sql();
    v_app    text := dba_objects_pg._application_name();
    v_ip     inet := dba_objects_pg._client_addr();
    v_cmd    uuid := dba_objects_pg._buffered_cmd_id();
BEGIN
    FOR obj IN
        SELECT classid, objid, objsubid, original, normal, is_temporary,
               object_type, schema_name, object_name, object_identity,
               address_names, address_args
        FROM pg_event_trigger_dropped_objects()
    LOOP
        INSERT INTO dba_objects_pg.dba_objects_history (
            command_id, event_type, command_tag, schema_name, object_name, object_type,
            object_identity, object_oid, in_extension, command_text,
            application_name, client_addr
        ) VALUES (
            v_cmd, 'sql_drop', TG_TAG, obj.schema_name, obj.object_name,
            upper(obj.object_type), obj.object_identity, obj.objid,
            false, v_sql, v_app, v_ip
        );

        -- Match by oid first (exact), then by identity (covers rows that
        -- came in via populate without an oid). We deliberately scope by
        -- schema_name + object_name + object_type and never fall through
        -- to a wildcard — the old script's nullif(..., current_schema)
        -- trick could match every schema.
        -- pg_event_trigger_dropped_objects() reports partitioned tables
        -- and partitions both as object_type='table', so when we fall
        -- back to name matching we accept any TABLE-family type.
        UPDATE dba_objects_pg.dba_objects_tracker
           SET status         = 'INVALID',
               last_ddl_time  = clock_timestamp(),
               ddl_operation  = TG_TAG,
               last_actor     = CURRENT_USER,
               last_command   = v_sql
         WHERE object_oid = obj.objid
            OR (
                schema_name = COALESCE(NULLIF(obj.schema_name, ''), schema_name)
                AND object_name = obj.object_name
                AND (
                     object_type = upper(obj.object_type)
                     OR (upper(obj.object_type) = 'TABLE'
                         AND object_type IN ('TABLE','PARTITION','PARTITIONED TABLE'))
                    )
               );
    END LOOP;
END;
$$ LANGUAGE plpgsql
   SECURITY DEFINER
   SET search_path = dba_objects_pg, pg_catalog;

-- ---------------------------------------------------------------------------
-- Seed the tracker from the current catalog.
--   * No pg_table_is_visible() filter — we don't want to miss schemas
--     outside the installer's search_path.
--   * Partitioned-table branch ordered correctly.
--   * Enums reported as 'TYPE' to match the event-trigger convention.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION dba_objects_pg.populate_existing_objects(truncatetable boolean DEFAULT false)
RETURNS bigint AS $$
DECLARE
    v_inserted bigint := 0;
    v_tmp      bigint;
BEGIN
    IF truncatetable THEN
        TRUNCATE dba_objects_pg.dba_objects_tracker;
    END IF;

    -- schemas
    INSERT INTO dba_objects_pg.dba_objects_tracker
        (schema_name, object_name, object_type, status, ddl_operation)
    SELECT n.nspname, n.nspname, 'SCHEMA', 'VALID', 'INITIAL_LOAD'
      FROM pg_catalog.pg_namespace n
     WHERE n.nspname NOT LIKE 'pg_%'
       AND n.nspname <> 'information_schema'
       AND n.nspname <> 'dba_objects_pg'
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS v_tmp = ROW_COUNT; v_inserted := v_inserted + v_tmp;

    -- relations
    INSERT INTO dba_objects_pg.dba_objects_tracker
        (schema_name, object_name, object_type, object_oid, status, ddl_operation)
    SELECT n.nspname,
           c.relname,
           CASE
               -- Oracle-style distinction: partitioned tables and
               -- partitions are kept separate from plain tables. The
               -- event trigger side resolves this via pg_class lookup.
               WHEN c.relkind = 'p'                        THEN 'PARTITIONED TABLE'
               WHEN c.relkind = 'r' AND c.relispartition   THEN 'PARTITION'
               WHEN c.relkind = 'r'                        THEN 'TABLE'
               WHEN c.relkind = 'v'                        THEN 'VIEW'
               WHEN c.relkind = 'm'                        THEN 'MATERIALIZED VIEW'
               WHEN c.relkind = 'S'                        THEN 'SEQUENCE'
               WHEN c.relkind IN ('i','I')                 THEN 'INDEX'
               WHEN c.relkind = 'f'                        THEN 'FOREIGN TABLE'
               ELSE 'OTHER'
           END,
           c.oid, 'VALID', 'INITIAL_LOAD'
      FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
     WHERE c.relkind IN ('r','p','v','m','S','i','I','f')
       AND n.nspname NOT LIKE 'pg_%'
       AND n.nspname <> 'information_schema'
       AND n.nspname <> 'dba_objects_pg'
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS v_tmp = ROW_COUNT; v_inserted := v_inserted + v_tmp;

    -- functions / procedures / aggregates
    INSERT INTO dba_objects_pg.dba_objects_tracker
        (schema_name, object_name, object_type, object_identity, object_oid, status, ddl_operation)
    SELECT n.nspname,
           p.proname || '(' || pg_catalog.pg_get_function_arguments(p.oid) || ')',
           CASE p.prokind
               WHEN 'f' THEN 'FUNCTION'
               WHEN 'p' THEN 'PROCEDURE'
               WHEN 'a' THEN 'AGGREGATE'
               WHEN 'w' THEN 'WINDOW'
           END,
           n.nspname || '.' || p.proname || '(' || pg_catalog.pg_get_function_identity_arguments(p.oid) || ')',
           p.oid, 'VALID', 'INITIAL_LOAD'
      FROM pg_catalog.pg_proc p
      JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
     WHERE n.nspname NOT LIKE 'pg_%'
       AND n.nspname <> 'information_schema'
       AND n.nspname <> 'dba_objects_pg'
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS v_tmp = ROW_COUNT; v_inserted := v_inserted + v_tmp;

    -- types / domains (enums reported as TYPE to match event-trigger output)
    INSERT INTO dba_objects_pg.dba_objects_tracker
        (schema_name, object_name, object_type, object_oid, status, ddl_operation)
    SELECT n.nspname,
           pg_catalog.format_type(t.oid, NULL),
           CASE t.typtype
               WHEN 'd' THEN 'DOMAIN'
               ELSE          'TYPE'
           END,
           t.oid, 'VALID', 'INITIAL_LOAD'
      FROM pg_catalog.pg_type t
      JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
     WHERE (t.typrelid = 0 OR (SELECT c.relkind = 'c' FROM pg_catalog.pg_class c WHERE c.oid = t.typrelid))
       AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_type el WHERE el.oid = t.typelem AND el.typarray = t.oid)
       AND n.nspname NOT LIKE 'pg_%'
       AND n.nspname <> 'information_schema'
       AND n.nspname <> 'dba_objects_pg'
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS v_tmp = ROW_COUNT; v_inserted := v_inserted + v_tmp;

    ANALYZE dba_objects_pg.dba_objects_tracker;
    RETURN v_inserted;
END;
$$ LANGUAGE plpgsql
   SET search_path = dba_objects_pg, pg_catalog;

-- ---------------------------------------------------------------------------
-- Convenience views
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW dba_objects_pg.dba_objects AS
SELECT
    object_id,
    CASE WHEN object_type IN ('FUNCTION','PROCEDURE','AGGREGATE','WINDOW')
         THEN regexp_replace(object_name, '(?:.*\.)?(\w+)\(.*', '\1')
         ELSE object_name
    END                       AS object_name,
    object_name               AS complete_object_name,
    object_identity,
    object_type,
    schema_name               AS owner,
    status,
    created_date,
    last_ddl_time,
    ddl_operation             AS last_ddl_operation,
    last_actor,
    last_command,
    object_oid
FROM dba_objects_pg.dba_objects_tracker
ORDER BY schema_name, object_name, object_type;

CREATE OR REPLACE VIEW dba_objects_pg.dba_objects_changes AS
SELECT
    event_id,
    event_time,
    statement_time,
    command_id,
    event_type,
    command_tag,
    schema_name,
    object_name,
    object_type,
    object_identity,
    command_text,
    current_user_    AS executed_by,
    session_user_    AS session_user,
    application_name,
    client_addr,
    backend_pid,
    transaction_id,
    object_oid,
    in_extension
FROM dba_objects_pg.dba_objects_history
ORDER BY event_time DESC;

-- ---------------------------------------------------------------------------
-- ddl_deployed — ONE ROW PER COMMAND, in deployment order.
-- A single DDL (e.g. CREATE TABLE t(id serial primary key)) emits several
-- rows from pg_event_trigger_ddl_commands() (table + sequence + index), all
-- sharing the same command_id. Grouping by command_id collapses them into
-- one replayable row with the affected objects as arrays.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW dba_objects_pg.ddl_deployed AS
SELECT
    MIN(statement_time)                           AS executed_at,
    command_tag,
    command_text,
    current_user_                                 AS executed_by,
    application_name,
    client_addr,
    backend_pid,
    transaction_id,
    command_id,
    array_agg(DISTINCT schema_name ORDER BY schema_name)
        FILTER (WHERE schema_name IS NOT NULL)    AS affected_schemas,
    array_agg(DISTINCT (COALESCE(schema_name,'') || '.' || object_name)
              ORDER BY (COALESCE(schema_name,'') || '.' || object_name))
        FILTER (WHERE object_name IS NOT NULL)    AS affected_objects,
    array_agg(DISTINCT object_type ORDER BY object_type)
        FILTER (WHERE object_type IS NOT NULL)    AS affected_types,
    bool_or(in_extension)                         AS from_extension,
    count(*)                                      AS event_rows
FROM dba_objects_pg.dba_objects_history
GROUP BY command_id, command_tag, command_text,
         current_user_, application_name, client_addr,
         backend_pid, transaction_id
ORDER BY MIN(statement_time);

-- ---------------------------------------------------------------------------
-- search_ddl — set-returning function for "what DDL ran recently".
-- Defaults to the last 24 h, chronological order (deployment order).
-- Filters are all optional and combine with AND.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION dba_objects_pg.search_ddl(
    p_since             interval  DEFAULT interval '1 day',
    p_schema            text      DEFAULT NULL,   -- ILIKE %...% on any affected schema
    p_object            text      DEFAULT NULL,   -- ILIKE %...% on any affected object
    p_actor             text      DEFAULT NULL,   -- exact match on executed_by
    p_tag               text      DEFAULT NULL,   -- exact match on command_tag
    p_include_extension boolean   DEFAULT false,
    p_limit             int       DEFAULT 1000
) RETURNS TABLE (
    executed_at      timestamptz,
    command_tag      text,
    affected_schemas text[],
    affected_objects text[],
    affected_types   text[],
    executed_by      text,
    application_name text,
    client_addr      inet,
    transaction_id   bigint,
    command_id       uuid,
    command_text     text
) LANGUAGE sql STABLE AS $$
    SELECT d.executed_at, d.command_tag, d.affected_schemas, d.affected_objects,
           d.affected_types, d.executed_by, d.application_name, d.client_addr,
           d.transaction_id, d.command_id, d.command_text
      FROM dba_objects_pg.ddl_deployed d
     WHERE d.executed_at > now() - p_since
       AND (p_tag    IS NULL OR d.command_tag = p_tag)
       AND (p_actor  IS NULL OR d.executed_by = p_actor)
       AND (p_schema IS NULL OR EXISTS (
                SELECT 1 FROM unnest(d.affected_schemas) s
                 WHERE s ILIKE '%' || p_schema || '%'))
       AND (p_object IS NULL OR EXISTS (
                SELECT 1 FROM unnest(d.affected_objects) o
                 WHERE o ILIKE '%' || p_object || '%'))
       AND (p_include_extension OR NOT d.from_extension)
     ORDER BY d.executed_at
     LIMIT p_limit;
$$;

-- ---------------------------------------------------------------------------
-- Event triggers — no WHEN TAG filter, so everything the engine emits is
-- captured (POLICY, STATISTICS, RULE, FOREIGN TABLE, COMMENT, PUBLICATION,
-- SUBSCRIPTION, EXTENSION, etc.). Extension-owned objects are silently
-- skipped inside the function so the tracker stays user-focused.
-- ---------------------------------------------------------------------------
DROP EVENT TRIGGER IF EXISTS dba_objects_ddl_start;
DROP EVENT TRIGGER IF EXISTS dba_objects_ddl_end;
DROP EVENT TRIGGER IF EXISTS dba_objects_ddl_drop;
-- also drop legacy names from prior versions of this script
DROP EVENT TRIGGER IF EXISTS ddl_command_end_trigger;
DROP EVENT TRIGGER IF EXISTS sql_drop_trigger;

CREATE EVENT TRIGGER dba_objects_ddl_start
    ON ddl_command_start
    EXECUTE FUNCTION dba_objects_pg.record_ddl_start();

CREATE EVENT TRIGGER dba_objects_ddl_end
    ON ddl_command_end
    EXECUTE FUNCTION dba_objects_pg.track_ddl_operations();

CREATE EVENT TRIGGER dba_objects_ddl_drop
    ON sql_drop
    EXECUTE FUNCTION dba_objects_pg.track_ddl_drops();
