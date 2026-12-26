-- The schema of the Turso engine, for development: one node, in one process.
--
-- It holds what the PostgreSQL schema holds, in the SQLite dialect, without what only a
-- cluster needs from the database itself: locks are the process's, notifications a
-- channel. There are no foreign keys; the engine removes what belongs to a removed row in
-- the statements that remove it. Times are seconds since the Unix epoch, as REAL.

CREATE TABLE replication_groups (
    name     TEXT PRIMARY KEY,
    -- Epoch of the group's current term. A new group has one before its first leader.
    epoch    INTEGER NOT NULL,
    node_id  TEXT,
    endpoint TEXT
);

CREATE TABLE contexts (
    name              TEXT PRIMARY KEY,
    replication_group TEXT    NOT NULL,
    -- Position the next event appended gets.
    next_token        INTEGER NOT NULL DEFAULT 0,
    -- The epoch of the group's term, which a write that carries an epoch must match.
    leader_epoch      INTEGER NOT NULL DEFAULT 0,
    -- How long an accepted command is given to handlers; none if commands are not accepted.
    command_deadline_ms INTEGER
);
CREATE INDEX contexts_replication_group ON contexts (replication_group);

-- Counters that only go up, as sequences do: `epoch` gives every term its epoch.
CREATE TABLE counters (
    name  TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);
INSERT INTO counters (name, value) VALUES ('epoch', 0);

CREATE TABLE dcb_events (
    context   TEXT    NOT NULL,
    sequence  INTEGER NOT NULL,
    timestamp INTEGER NOT NULL,
    name      TEXT    NOT NULL,
    body      BLOB    NOT NULL,
    PRIMARY KEY (context, sequence)
);
CREATE INDEX dcb_events_name ON dcb_events (context, name, sequence);
CREATE INDEX dcb_events_timestamp ON dcb_events (context, timestamp, sequence);

CREATE TABLE dcb_tags (
    context  TEXT    NOT NULL,
    sequence INTEGER NOT NULL,
    key      BLOB    NOT NULL,
    value    BLOB    NOT NULL,
    -- Order in which the event's tags were given or added, within the event.
    ordinal  INTEGER NOT NULL,
    PRIMARY KEY (context, key, value, sequence)
);
CREATE INDEX dcb_tags_sequence ON dcb_tags (context, sequence);

CREATE TABLE dcb_snapshots (
    context  TEXT    NOT NULL,
    key      BLOB    NOT NULL,
    sequence INTEGER NOT NULL,
    body     BLOB    NOT NULL,
    PRIMARY KEY (context, key, sequence)
);

CREATE TABLE append_receipts (
    context        TEXT    NOT NULL,
    id             TEXT    NOT NULL,
    first_position INTEGER NOT NULL,
    next_position  INTEGER NOT NULL,
    written_at     REAL    NOT NULL,
    PRIMARY KEY (context, id)
);

CREATE TABLE commands (
    context    TEXT NOT NULL,
    id         TEXT NOT NULL,
    name       TEXT NOT NULL DEFAULT '',
    answer     BLOB,
    written_at REAL NOT NULL,
    PRIMARY KEY (context, id)
);

-- The commands that were accepted and have not ended. A row without a node was given back;
-- the hold is a number the row gets anew each time it is taken.
CREATE TABLE accepted_commands (
    context     TEXT NOT NULL,
    id          TEXT NOT NULL,
    name        TEXT NOT NULL,
    body        BLOB NOT NULL,
    node        TEXT,
    hold        INTEGER NOT NULL,
    accepted_at REAL NOT NULL,
    deadline_at REAL NOT NULL,
    PRIMARY KEY (context, id)
);
CREATE INDEX accepted_commands_name ON accepted_commands (context, name, accepted_at);

CREATE TABLE persistent_streams (
    context           TEXT    NOT NULL,
    stream_id         TEXT    NOT NULL,
    name              TEXT    NOT NULL,
    segments          INTEGER NOT NULL,
    policy            TEXT    NOT NULL,
    -- A JSON array of strings.
    policy_parameters TEXT    NOT NULL,
    filter            TEXT    NOT NULL,
    selection         BLOB,
    incarnation       INTEGER NOT NULL,
    resets            INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (context, stream_id)
);

CREATE TABLE persistent_stream_connections (
    id        TEXT PRIMARY KEY,
    context   TEXT NOT NULL,
    stream_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    selection BLOB,
    seen_at   REAL NOT NULL,
    steady_since REAL NOT NULL
);
CREATE INDEX persistent_stream_connections_stream ON persistent_stream_connections (context, stream_id);

CREATE TABLE persistent_stream_segments (
    context      TEXT    NOT NULL,
    stream_id    TEXT    NOT NULL,
    segment      INTEGER NOT NULL,
    position     INTEGER NOT NULL,
    replay_until INTEGER NOT NULL DEFAULT -1,
    owner        TEXT,
    error        TEXT    NOT NULL DEFAULT '',
    epoch        INTEGER NOT NULL DEFAULT 0,
    closing_since REAL,
    PRIMARY KEY (context, stream_id, segment)
);

CREATE TABLE nodes (
    name      TEXT PRIMARY KEY,
    host_name TEXT    NOT NULL,
    grpc_port INTEGER NOT NULL,
    http_port INTEGER NOT NULL,
    seen_at   REAL    NOT NULL,
    steady_since REAL NOT NULL
);

CREATE TABLE platform_clients (
    id        TEXT PRIMARY KEY,
    context   TEXT NOT NULL,
    client_id TEXT NOT NULL,
    component TEXT NOT NULL,
    version   TEXT NOT NULL,
    node      TEXT NOT NULL,
    seen_at   REAL NOT NULL
);

CREATE TABLE request_handlers (
    connection TEXT NOT NULL,
    kind       TEXT NOT NULL,
    name       TEXT NOT NULL,
    context    TEXT NOT NULL,
    client_id  TEXT NOT NULL,
    component  TEXT NOT NULL,
    load       INTEGER NOT NULL,
    node       TEXT NOT NULL,
    endpoint   TEXT NOT NULL,
    PRIMARY KEY (connection, kind, name)
);

CREATE TABLE processor_instances (
    stream_id   TEXT NOT NULL,
    processor   TEXT NOT NULL,
    token_store TEXT NOT NULL,
    info        BLOB NOT NULL,
    reported_at REAL NOT NULL,
    PRIMARY KEY (stream_id, processor)
);

CREATE TABLE processor_instructions (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    instruction_id TEXT    NOT NULL,
    stream_id      TEXT    NOT NULL,
    body           BLOB    NOT NULL,
    awaited        INTEGER NOT NULL,
    sent           INTEGER NOT NULL DEFAULT 0,
    -- 'success', 'accepted', or 'failure', once the client answered.
    outcome        TEXT,
    error_code     TEXT    NOT NULL DEFAULT '',
    error_message  TEXT    NOT NULL DEFAULT '',
    created_at     REAL    NOT NULL
);
CREATE INDEX processor_instructions_stream ON processor_instructions (stream_id);
CREATE INDEX processor_instructions_instruction ON processor_instructions (instruction_id);

CREATE TABLE processor_balancing (
    context        TEXT NOT NULL,
    processor      TEXT NOT NULL,
    token_store    TEXT NOT NULL,
    strategy       TEXT NOT NULL,
    balance_due_at REAL,
    run_until      REAL,
    run            INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (context, processor, token_store)
);
