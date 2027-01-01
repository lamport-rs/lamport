-- The schema of the PostgreSQL engine.

-- Clients know a context by its name, and rows refer to it by its identifier, which no other context receives.
--
-- A deletion frees the name at once. The row stays without a name until everything that the context stored is removed.
-- A new context with the same name has another identifier.
CREATE TABLE contexts (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name          text UNIQUE,
    -- The position that the next event receives. Appends lock the row, so positions have no gaps, and events become
    -- visible in order.
    next_position bigint NOT NULL DEFAULT 0,
    former_name   text,
    deleted_at    timestamptz,
    CHECK ((name IS NULL) = (deleted_at IS NOT NULL))
);

-- The tables below have no foreign key to the context. PostgreSQL would check it for each row, and remove all rows in
-- the transaction that deletes the context.

CREATE TABLE events (
    context_id bigint  NOT NULL,
    position   bigint  NOT NULL,
    timestamp  bigint  NOT NULL,
    name       text    NOT NULL,
    body       bytea   NOT NULL,
    -- The tags, in the order of the append. A read returns them from the rows that it reads anyway.
    tag_keys   bytea[] NOT NULL,
    tag_values bytea[] NOT NULL,
    PRIMARY KEY (context_id, position)
);
CREATE INDEX events_name ON events (context_id, name, position);
CREATE INDEX events_timestamp ON events (context_id, timestamp, position);

-- The same tags, to find events by.
CREATE TABLE event_tags (
    context_id bigint NOT NULL,
    position   bigint NOT NULL,
    key        bytea  NOT NULL,
    value      bytea  NOT NULL,
    PRIMARY KEY (context_id, key, value, position)
);

-- The newest snapshot of each key.
CREATE TABLE snapshots (
    context_id bigint NOT NULL,
    key        bytea  NOT NULL,
    -- The state contains the events below this position.
    position   bigint NOT NULL,
    -- Beside the body, so that a read doesn't transfer a body whose version it can't use.
    version    text   NOT NULL,
    body       bytea  NOT NULL,
    PRIMARY KEY (context_id, key)
);

-- The subscriptions. Each change locks the row before it reads or changes the segments.
CREATE TABLE subscriptions (
    context_id bigint  NOT NULL,
    -- Sorted by bytes, as on Turso.
    name       text    NOT NULL COLLATE "C",
    -- Random, so that no later subscription has it, also after the database lost commits.
    id         bigint  NOT NULL DEFAULT hashtextextended(gen_random_uuid()::text, 0),
    -- The criteria and the order, encoded.
    selection  bytea   NOT NULL,
    paused     boolean NOT NULL DEFAULT false,
    -- Raised by each change after which earlier confirmations no longer count: a reset, another number of segments,
    -- and another selection.
    epoch      bigint  NOT NULL DEFAULT 0,
    resets     bigint  NOT NULL DEFAULT 0,
    PRIMARY KEY (context_id, name)
);

-- The segments of the subscriptions, numbered from 0 without gaps.
CREATE TABLE subscription_segments (
    context_id      bigint  NOT NULL,
    subscription_id bigint  NOT NULL,
    segment         integer NOT NULL,
    -- Every event of the segment below this position is done.
    next_position   bigint  NOT NULL,
    -- Why a consumer can't handle the next event. Empty if it can.
    failure         text    NOT NULL DEFAULT '',
    PRIMARY KEY (context_id, subscription_id, segment)
);

-- The positions of appends with a write identifier, so that a repeated append isn't stored again. The nodes remove
-- old rows, also those of deleted contexts.
CREATE TABLE append_receipts (
    context_id     bigint      NOT NULL,
    write_id       text        NOT NULL,
    first_position bigint      NOT NULL,
    next_position  bigint      NOT NULL,
    written_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (context_id, write_id)
);
CREATE INDEX append_receipts_written_at ON append_receipts (written_at);
