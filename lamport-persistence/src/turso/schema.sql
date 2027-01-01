-- The schema of the Turso engine, for development. Each change raises SCHEMA_VERSION.
--
-- It holds the same as the PostgreSQL schema. A deletion removes everything that belongs to the context.

CREATE TABLE contexts (
    -- AUTOINCREMENT, so that no other context receives the identifier of a deleted one.
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    name          TEXT    NOT NULL UNIQUE,
    next_position INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE events (
    context_id INTEGER NOT NULL,
    position   INTEGER NOT NULL,
    timestamp  INTEGER NOT NULL,
    name       TEXT    NOT NULL,
    body       BLOB    NOT NULL,
    PRIMARY KEY (context_id, position)
);
CREATE INDEX events_name ON events (context_id, name, position);
CREATE INDEX events_timestamp ON events (context_id, timestamp, position);

CREATE TABLE event_tags (
    context_id INTEGER NOT NULL,
    position   INTEGER NOT NULL,
    key        BLOB    NOT NULL,
    value      BLOB    NOT NULL,
    -- Place among the tags of the event, in the order of the append.
    ordinal    INTEGER NOT NULL,
    PRIMARY KEY (context_id, key, value, position)
);
CREATE INDEX event_tags_position ON event_tags (context_id, position);

CREATE TABLE snapshots (
    context_id INTEGER NOT NULL,
    key        BLOB    NOT NULL,
    position   INTEGER NOT NULL,
    version    TEXT    NOT NULL,
    body       BLOB    NOT NULL,
    PRIMARY KEY (context_id, key)
);

CREATE TABLE subscriptions (
    context_id INTEGER NOT NULL,
    name       TEXT    NOT NULL,
    id         INTEGER NOT NULL,
    selection  BLOB    NOT NULL,
    paused     INTEGER NOT NULL DEFAULT 0,
    epoch      INTEGER NOT NULL DEFAULT 0,
    resets     INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (context_id, name)
);

CREATE TABLE subscription_segments (
    context_id      INTEGER NOT NULL,
    subscription_id INTEGER NOT NULL,
    segment         INTEGER NOT NULL,
    next_position   INTEGER NOT NULL,
    failure         TEXT    NOT NULL DEFAULT '',
    PRIMARY KEY (context_id, subscription_id, segment)
);

CREATE TABLE append_receipts (
    context_id     INTEGER NOT NULL,
    write_id       TEXT    NOT NULL,
    first_position INTEGER NOT NULL,
    next_position  INTEGER NOT NULL,
    -- Seconds since the Unix epoch.
    written_at     INTEGER NOT NULL,
    PRIMARY KEY (context_id, write_id)
);
