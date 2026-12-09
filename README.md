# Tracking Database Objects: Bringing Oracle's DBA_OBJECTS to PostgreSQL

If you've worked with Oracle databases, you know how handy `DBA_OBJECTS` is—it's like having a live inventory of everything in your database that tracks every table, index, function, and view. You can see when objects were created, last modified, and whether they're valid or broken.

PostgreSQL doesn't have this out of the box. But what if you're migrating from Oracle or just want that same visibility? That's exactly why we built a PostgreSQL wrapper that mimics `DBA_OBJECTS` for DDL tracking using event triggers features.

**Disclaimer:** This tool is intended for testing and development environments. It should not be used in production without thorough testing and understanding of its implications.

## What Does DBA_OBJECTS Do in Oracle?

Think of `DBA_OBJECTS` as your database's logbook. It automatically tracks:

*   **What exists**: Tables, views, indexes, sequences, functions—everything.
*   **When it changed**: Creation dates and last modification times.
*   **Its health**: Whether objects are valid or have errors that can be caused due to dependencies.

When you create a table, it shows up immediately. Alter it? The timestamp updates. Drop it? It disappears from the view. No setup required—it just works.

## The PostgreSQL Challenge

PostgreSQL has system catalogs like `pg_class` and `pg_namespace`, but they don't track modification history or object status the way Oracle does. You can see what exists now, but you can't easily answer questions like "What changed last week?" or "When was this object created?"

Some of the options available in PostgreSQL to track DDL activities are not as seamless as in databases like Oracle. One common approach is setting `log_statement = 'ddl'` in `postgresql.conf`, which captures DDL statements in server logs. However, this information resides only in text log files, not within the database itself, making it harder to query or analyze changes directly from SQL. While it provides basic visibility into DDL operations, it lacks the convenience of an in-database, queryable audit trail that DBAs often rely on for efficient change tracking and compliance.

## Our Solution: An Event Trigger-Based Tracker

We built a custom tracking system that brings Oracle's `DBA_OBJECTS` experience to PostgreSQL, currently focused on DDL tracking.

### How it works:

1.  **Initial population**: `populate_existing_objects()` scans the catalog and loads every schema / table / view / mview / sequence / index / function / procedure / aggregate / type / domain into the tracker.
2.  **Event triggers**: Three triggers (`ddl_command_start`, `ddl_command_end`, `sql_drop`) fire on every DDL. They (a) upsert the current state into `dba_objects_tracker`, and (b) append a full audit row to `dba_objects_history` — including the SQL text that was run.
3.  **Audit trail**: Every DDL event is preserved in `dba_objects_history` with the actual command text, the role that ran it, the application_name, client IP, backend PID, and transaction id.

### What you can track:

*   **Current state** via `dba_objects` — tables, views, materialized views, indexes, sequences, functions, procedures, aggregates, schemas, types, domains, policies, statistics, foreign tables, publications, subscriptions (anything the engine emits through event triggers).
*   **Full change history** via `dba_objects_changes` — every CREATE / ALTER / DROP / COMMENT / GRANT since install, with:
    *   `command_text` — the actual SQL that was executed
    *   `executed_by`, `session_user`, `application_name`, `client_addr`, `backend_pid`, `transaction_id`
    *   `event_time` (millisecond resolution via `clock_timestamp()`)
*   **Creation vs last modification** — `created_date` is set on first CREATE and *preserved* across `CREATE OR REPLACE`; `last_ddl_time` moves on every change.
*   **Renames** are detected by OID and update the existing row in place (no ghost under the old name).

### What you cannot track:

*   Dependency-driven invalidity (Postgres doesn't expose this the way Oracle does).
*   Per-row DML (this is a *schema* tracker; use pgaudit or a trigger-based audit for data changes).

## Why This Matters

For Oracle DBAs moving to PostgreSQL, this wrapper feels instantly familiar. You get the same auditing capabilities you're used to, without learning entirely new system catalogs.

Even if you're a PostgreSQL-native team, having centralized object tracking means:

*   **Easier troubleshooting**: Quickly identify when and how objects changed.
*   **Better auditing**: See who created what and when.
*   **No log parsing**: Query structured data instead of `grep`-ing through text files.
*   **Zero application changes**: Works transparently at the database level.

## The Bottom Line

Object tracking is more than a convenience—it’s essential for managing production databases effectively. PostgreSQL already provides powerful hooks like event triggers for tracking schema changes, but setting them up efficiently can take effort.

That’s where we’ve stepped in. We’ve built an enhanced wrapper that brings Oracle-like object tracking simplicity to PostgreSQL. Whether you're migrating from Oracle or looking to streamline object visibility, our solution delivers the enterprise-grade insights every DBA needs.

## Usage

Run the installer against a role with event-trigger privilege (normally a superuser):

```bash
psql -U postgres -d your_database -f dba_object_event_trigger.sql
```

Seed the tracker from the existing catalog:

```sql
SELECT dba_objects_pg.populate_existing_objects(true);  -- true = truncate first
```

Current state (Oracle-ish DBA_OBJECTS):

```sql
SELECT * FROM dba_objects_pg.dba_objects;
```

Change history (the new audit trail):

```sql
SELECT event_time, command_tag, schema_name, object_name,
       command_text, executed_by, application_name
  FROM dba_objects_pg.dba_objects_changes
 WHERE event_time > now() - interval '1 day'
 ORDER BY event_time DESC;
```

### Replaying a deployment

`dba_objects_history` is per-event (one row per object touched); for a clean deployment replay you want one row per *command*. The `ddl_deployed` view groups events by `command_id` — a UUID generated once per `ddl_command_start` and stamped on every history row that command produces — and the `search_ddl()` function wraps it with filters.

Each DDL inside a `BEGIN ... COMMIT` gets its own `last_ddl_time` and its own `command_id`, so 100 statements in one transaction give you 100 rows, not 1.

```sql
-- Everything deployed in the last day, in order
SELECT * FROM dba_objects_pg.search_ddl();

-- Last week's deployments touching the 'app' schema
SELECT * FROM dba_objects_pg.search_ddl(
    p_since  => interval '7 days',
    p_schema => 'app'
);

-- Only CREATE TABLE statements by a specific deployment user
SELECT * FROM dba_objects_pg.search_ddl(
    p_since => interval '1 day',
    p_tag   => 'CREATE TABLE',
    p_actor => 'deploy_bot'
);

-- Regenerate a .sql file for the last hour's deployment
\copy (SELECT command_text || E';' FROM dba_objects_pg.search_ddl(p_since => interval '1 hour')) TO '/tmp/replay.sql'
```

**Caveat on `command_text`:** PostgreSQL's `current_query()` returns the top-level statement being executed by the backend. If a client sends 100 DDLs as a single multi-statement `PQexec` batch, every event trigger inside that batch sees the whole batch as `current_query()` — so all 100 rows share the same `command_text`. Standard `psql -f file.sql` sends each `;`-terminated statement on its own, so each gets its own text (this is what we tested). Inside a `DO $$ ... END $$` block, `command_text` is the DO wrapper, not the inner statement — which is what you need anyway to replay it.

### Running on managed Postgres (Aiven, RDS, Cloud SQL)

`CREATE EVENT TRIGGER` requires a true superuser. On **Aiven**, `avnadmin` is not superuser and the `aiven_extras` extension does not expose an event-trigger helper — the trigger half of this script will fail with `permission denied to create event trigger`. The tracker tables, history table, and `populate_existing_objects()` still install fine. You can then run `SELECT dba_objects_pg.populate_existing_objects(true);` on a schedule as a degraded "snapshot" mode (you'll see current state, but you won't see per-command history). The same caveat applies to any managed Postgres that doesn't expose superuser.


## Usage Examples

Here are some examples of how the `dba_objects` view tracks DDL changes.

### Table DDL

1.  **Create a new table:**

    ```sql
    CREATE TABLE public.employees (
        id SERIAL PRIMARY KEY,
        name TEXT
    );
    ```

    Now, query the `dba_objects` view:

    ```sql
    SELECT object_name, object_type, owner, last_ddl_operation
    FROM dba_objects_pg.dba_objects
    WHERE object_name = 'employees';
    ```

    **Result:**

| object_name | object_type | owner | last_ddl_operation |
| :--- | :--- | :--- | :--- |
| employees | TABLE | public | CREATE TABLE |

2.  **Alter the table:**

    ```sql
    ALTER TABLE public.employees ADD COLUMN salary NUMERIC;
    ```

    Query the `dba_objects` view again:

    ```sql
    SELECT object_name, object_type, owner, last_ddl_operation, last_ddl_time
    FROM dba_objects_pg.dba_objects
    WHERE object_name = 'employees';
    ```

    The `last_ddl_operation` will now be `ALTER TABLE` and the `last_ddl_time` will be updated.

### Function DDL

1.  **Create a new function:**

    ```sql
    CREATE OR REPLACE FUNCTION public.get_employee_count()
    RETURNS INT AS $$
    BEGIN
        RETURN (SELECT count(*) FROM public.employees);
    END;
    $$ LANGUAGE plpgsql;
    ```

    Query the `dba_objects` view:

    ```sql
    SELECT object_name, object_type, owner, last_ddl_operation
    FROM dba_objects_pg.dba_objects
    WHERE object_name = 'get_employee_count';
    ```

    **Result:**

| object_name | object_type | owner | last_ddl_operation |
| :--- | :--- | :--- | :--- |
| get_employee_count | FUNCTION | public | CREATE FUNCTION |

2.  **Alter the function:**

    ```sql
    CREATE OR REPLACE FUNCTION public.get_employee_count()
    RETURNS INT AS $$
    BEGIN
        -- A small change
        RETURN (SELECT count(*) FROM public.employees WHERE name IS NOT NULL);
    END;
    $$ LANGUAGE plpgsql;
    ```

    Querying the `dba_objects` view again will show the `last_ddl_operation` as `CREATE FUNCTION` (since `CREATE OR REPLACE` is used) and an updated `last_ddl_time`. `created_date` stays at the original creation time.

### Seeing the exact SQL that ran

```sql
SELECT event_time, executed_by, application_name, command_text
  FROM dba_objects_pg.dba_objects_changes
 WHERE schema_name = 'app' AND object_name = 'employees'
 ORDER BY event_time;
```

| event_time | executed_by | application_name | command_text |
| :--- | :--- | :--- | :--- |
| 2026-12-09 06:58:23 | postgres | regression_v2 | CREATE TABLE app.employees (id serial PRIMARY KEY, name text); |
| 2026-12-09 06:58:23 | postgres | regression_v2 | ALTER TABLE app.employees ADD COLUMN salary numeric; |
