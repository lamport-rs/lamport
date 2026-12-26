-- The schema of the PostgreSQL engine.
--
-- Plain SQL on stock PostgreSQL: no extension, no parameter, no privilege beyond owning the
-- schema, so that it runs on Amazon RDS for PostgreSQL as an ordinary master user. The
-- schema is created once, here; Lamport changes no table at run time.

-- ---- Contexts and their leaders ---------------------------------------------------------

-- A replication group is a set of contexts with one leader, one term, and one lock: a node
-- that leads the group leads every context in it, so an election, a registration, and an
-- announcement cover all of them at once. A context is created in the group it names, or in
-- a group of its own name, and a group exists for as long as a context belongs to it.
--
-- Who leads is decided by a session-level advisory lock, one per group, which the leader
-- holds on a connection of its own for as long as it leads; the lock is gone the moment that
-- connection is. The lock says who may lead; this row says who does, and is the registry
-- where the other nodes find the leader. A row without a node is a group whose leader
-- stepped down and has not been replaced yet, or a new one that had none so far.
CREATE TABLE replication_groups (
    name       text PRIMARY KEY,
    epoch      bigint      NOT NULL,
    node_id    text,
    endpoint   text,
    elected_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((node_id IS NULL) = (endpoint IS NULL))
);

-- Every change of leader takes the next value, and so does a new group: one that is deleted and
-- created again is in a later term than before. Values are never reused, so an epoch names one
-- term of one leader, unless the database goes back and loses the last of them.
CREATE SEQUENCE replication_group_epochs;

-- A context is an isolated event store. Appends lock its row, so positions are gap-free and
-- become visible in order.
--
-- A context is known to clients by its name and to the rows it stores by its identifier,
-- which it keeps for as long as it exists and which no other context ever gets. Deleting a
-- context frees its name at once, in a short transaction that also removes the little that
-- refers to it by name; the row stays, without a name, until what the context stored has
-- been removed a batch at a time (Store::reclaim), and then goes. A context of the same
-- name created in between is another context, with another identifier, and starts empty.
CREATE TABLE contexts (
    id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- The name clients know the context by; none once it is deleted.
    name              text UNIQUE,
    -- Position the next event appended gets.
    next_token        bigint NOT NULL DEFAULT 0,
    -- The fencing token: the epoch of the term of the context's group. It lives on the row
    -- every write locks, so a write reads it in the statement that takes the lock, and a
    -- change of leader, which writes it to every context of the group, waits for the writes
    -- in flight and is seen by every later one. A new context takes it from its group.
    leader_epoch      bigint NOT NULL DEFAULT 0,
    -- Names one history of the context's events, for what the nodes keep of them in memory. It
    -- is replaced by a random value whenever another event may since have come to a position
    -- that held one before, as when the database lost its last commits. Compared, never
    -- ordered or counted up: a count would go back with the rest and come to the same value.
    revision          bigint NOT NULL DEFAULT 0,
    -- The group the context is led with; none once it is deleted.
    replication_group text REFERENCES replication_groups (name),
    -- The name a deleted context had, and when it was deleted.
    former_name       text,
    deleted_at        timestamptz,
    -- How long an accepted command is given to handlers; none if the context's commands
    -- are not accepted before they are handled (accepted_commands).
    command_deadline_ms bigint,
    CHECK ((name IS NULL) = (deleted_at IS NOT NULL)),
    CHECK (name IS NULL OR replication_group IS NOT NULL)
);
CREATE INDEX contexts_replication_group ON contexts (replication_group);

-- ---- Events, tags, and snapshots -------------------------------------------------------

-- Every context is a DCB context: tagged events, and snapshots under a key.
--
-- These grow with a context, and are keyed by its identifier. They refer to it by no
-- foreign key: a key would be checked for every row written, and would remove them all in
-- the transaction that deletes the context. The store writes them only while the context
-- exists, under its row's lock or a share of it, and the reclaimer removes them after.
CREATE TABLE dcb_events (
    context_id bigint  NOT NULL,
    sequence   bigint  NOT NULL,
    timestamp  bigint  NOT NULL,
    name       text    NOT NULL,
    body       bytea   NOT NULL,
    -- The event's tags, in the order they were given or added, so that a read of events
    -- returns them from the rows it reads anyway.
    tag_keys   bytea[] NOT NULL DEFAULT '{}',
    tag_values bytea[] NOT NULL DEFAULT '{}',
    PRIMARY KEY (context_id, sequence)
);
CREATE INDEX dcb_events_name ON dcb_events (context_id, name, sequence);
CREATE INDEX dcb_events_timestamp ON dcb_events (context_id, timestamp, sequence);

-- Finds events by tag, which its primary key does; the event holds its tags itself. The
-- store writes it in the statement that writes the event or changes its tags.
CREATE TABLE dcb_tags (
    context_id bigint NOT NULL,
    sequence   bigint NOT NULL,
    key        bytea  NOT NULL,
    value      bytea  NOT NULL,
    PRIMARY KEY (context_id, key, value, sequence)
);

CREATE TABLE dcb_snapshots (
    context_id bigint NOT NULL,
    key        bytea  NOT NULL,
    sequence   bigint NOT NULL,
    body       bytea  NOT NULL,
    PRIMARY KEY (context_id, key, sequence)
);

-- What became of the appends one node sent on to another, or a client named.
--
-- An append that may be sent again carries an identifier. The leader stores it with the
-- positions the append got, in the transaction that writes the events; an append sent again
-- under the same identifier gets the positions of the first time instead of a second copy of
-- the events. Rows are needed for as long as an append may be sent again, which is seconds;
-- the nodes remove them after some minutes. The table is logged: a row has to survive
-- whatever made the append be sent again, a failover of the database included.
--
-- Rows grow with a context's appends, so they are keyed by the context's identifier. They
-- refer to it by no foreign key, which PostgreSQL would check for each row. The rows of a
-- deleted context go as all others do, some minutes later: nothing finds them before, as
-- every statement looks the context up by its name.
CREATE TABLE append_receipts (
    context_id     bigint      NOT NULL,
    id             text        NOT NULL,
    first_position bigint      NOT NULL,
    next_position  bigint      NOT NULL,
    written_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (context_id, id)
);
CREATE INDEX append_receipts_written_at ON append_receipts (written_at);

-- The commands that are done, and what they were answered with.
--
-- A command is named by its identifier. A command sent again under an identifier that has a
-- row is answered with the row's answer, and is not given to a handler again. Only success
-- is recorded: a command that failed changed nothing, and sending it again runs it again.
-- The answer is in the form of the protocol that recorded it.
--
-- The append of the events that handling a command made writes the command's row, in the
-- statement that writes the events, without an answer and without the name; the answer and
-- the name join the row when the handler answers. An append whose command has a row is
-- refused, so a command handled twice stores its events once. A row without an answer is a
-- command whose events are stored and whose handler stopped before it answered.
--
-- Rows grow with a context's use, so they are keyed by the context's identifier and refer
-- to it by no foreign key. The nodes remove a row once it is older than the retention, and
-- that is also what removes the rows of a deleted context: nothing finds them before, as
-- every statement looks the context up by its name. The table is logged: a row has to
-- survive whatever made the command be sent again.
CREATE TABLE commands (
    context_id bigint      NOT NULL,
    id         text        NOT NULL,
    name       text        NOT NULL DEFAULT '',
    answer     bytea,
    written_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (context_id, id)
);
CREATE INDEX commands_written_at ON commands (written_at);

-- The commands that were accepted and have not ended, in contexts that accept them
-- (contexts.command_deadline_ms).
--
-- An accepted command waits for a handler and is given to one again when its handler or
-- its node is lost. The row goes when the command ends: with its answer, which joins
-- "commands" in the same statement, with an error of its handler, or at its deadline.
--
-- One node has a command at a time, and sees it through. It has it for as long as it lives,
-- which its row in "nodes" tells; a row without a node was given back. Another node takes a
-- command that nobody living has when a client sends it there, or when it holds a handler
-- for it.
--
-- Each time a node takes a command the row gets a new hold, a number of the sequence. The
-- node names it in everything it does to the row from then on, so that what a holder
-- before it still does changes nothing.
--
-- Keyed as "commands" is, and logged for the same reason. What a deleted context leaves
-- here is found by nobody, and is removed with what the context stored.
CREATE SEQUENCE accepted_command_holds;
CREATE TABLE accepted_commands (
    context_id  bigint      NOT NULL,
    id          text        NOT NULL,
    name        text        NOT NULL,
    -- The command, in the form of the protocol that accepted it.
    body        bytea       NOT NULL,
    node        text,
    hold        bigint      NOT NULL,
    accepted_at timestamptz NOT NULL DEFAULT now(),
    deadline_at timestamptz NOT NULL,
    PRIMARY KEY (context_id, id)
);
CREATE INDEX accepted_commands_deadline_at ON accepted_commands (deadline_at);
-- What a node claims: the commands of the names its handlers subscribe to, oldest first.
CREATE INDEX accepted_commands_name ON accepted_commands (context_id, name, accepted_at);
-- What a node has, which it looks for and gives back by its name.
CREATE INDEX accepted_commands_node ON accepted_commands (node) WHERE node IS NOT NULL;

-- ---- The cluster ------------------------------------------------------------------------

-- Nodes that serve this database. A node refreshes its row while it runs.
CREATE TABLE nodes (
    name      text PRIMARY KEY,
    host_name text        NOT NULL,
    grpc_port integer     NOT NULL,
    http_port integer     NOT NULL,
    seen_at   timestamptz NOT NULL DEFAULT now(),
    -- Since when it refreshes seen_at without a gap. After one, the others may have had the
    -- same gap, as when the database was away, and it does not take over their commands.
    steady_since timestamptz NOT NULL DEFAULT now()
);

-- ---- Persistent streams -----------------------------------------------------------------

-- These, and the balancing of event processors, refer to a context by name and are small:
-- they go in the transaction that deletes the context.

-- A named subscription whose progress the server tracks per segment.
CREATE TABLE persistent_streams (
    context           text    NOT NULL REFERENCES contexts (name) ON DELETE CASCADE,
    stream_id         text    NOT NULL,
    name              text    NOT NULL,
    segments          integer NOT NULL,
    policy            text    NOT NULL,
    policy_parameters text[]  NOT NULL,
    filter            text    NOT NULL,
    -- What a subscription of Lamport's own protocol selects and keeps in order, as its frontend
    -- encoded it. Its filter is a text for people then.
    selection         bytea,
    -- Tells the stream from every other there was, one deleted under its name included: random,
    -- as a count kept in the database would go back with it.
    incarnation       bigint  NOT NULL,
    -- How often the stream was reset. With the incarnation it tells an event that comes again
    -- from one that is to be handled anew.
    resets            bigint  NOT NULL DEFAULT 0,
    PRIMARY KEY (context, stream_id)
);

-- A client connection to a stream, on any node. A connection that stops refreshing seen_at
-- is considered gone and its segments are handed to the others.
CREATE TABLE persistent_stream_connections (
    id        text PRIMARY KEY,
    context   text NOT NULL,
    stream_id text NOT NULL,
    client_id text NOT NULL,
    -- The selection of the stream it serves. It has no share of a stream with another one.
    selection bytea,
    seen_at   timestamptz NOT NULL DEFAULT now(),
    -- Since when it refreshes seen_at without a gap. After one, the others may have had the
    -- same gap, as when the database was away, and it does not take them for gone at once.
    steady_since timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (context, stream_id) REFERENCES persistent_streams (context, stream_id) ON DELETE CASCADE
);
CREATE INDEX persistent_stream_connections_stream ON persistent_stream_connections (context, stream_id);

CREATE TABLE persistent_stream_segments (
    context      text    NOT NULL,
    stream_id    text    NOT NULL,
    segment      integer NOT NULL,
    -- Position of the last event the consumer confirmed, or -1 if none.
    position     bigint  NOT NULL,
    -- Events up to this position were delivered before a reset and count as replays.
    replay_until bigint  NOT NULL DEFAULT -1,
    -- Connection that currently consumes the segment, if any.
    owner        text REFERENCES persistent_stream_connections (id) ON DELETE SET NULL,
    error        text    NOT NULL DEFAULT '',
    -- Incremented by a reset, by a new division or selection of the stream, when the segment is
    -- taken from an owner that never said it was done, and when the database lost events that were read
    -- for it, so that what a client confirms of an earlier delivery is told from what it
    -- confirms of this one.
    epoch        bigint  NOT NULL DEFAULT 0,
    -- When the owner was told to give the segment up while its client still had events of it.
    -- It stays the owner until the client is done with them, it is gone, or a limit is up.
    closing_since timestamptz,
    PRIMARY KEY (context, stream_id, segment),
    FOREIGN KEY (context, stream_id) REFERENCES persistent_streams (context, stream_id) ON DELETE CASCADE
);

-- ---- Event processors --------------------------------------------------------------------

-- What clients report about their event processors over the platform channel, and the
-- instructions for them, are UNLOGGED: each row is rewritten every couple of seconds by the
-- connection that owns it, or lives for seconds, and is worthless once that connection ends.
-- UNLOGGED is stock PostgreSQL. On Amazon RDS the contents are lost on crash recovery and on
-- failover, and are absent from read replicas; connections write their rows again within
-- one refresh.

-- A client's platform connection that has said who it is, on any node. A connection that
-- stops refreshing seen_at is considered gone.
CREATE UNLOGGED TABLE platform_clients (
    -- Generated by the server, one per platform connection.
    id        text PRIMARY KEY,
    -- Not a reference to contexts: a client may connect under any context name.
    context   text NOT NULL,
    client_id text NOT NULL,
    component text NOT NULL,
    version   text NOT NULL,
    -- The node holding the connection.
    node      text NOT NULL,
    seen_at   timestamptz NOT NULL DEFAULT now()
);

-- The subscription of a connected handler to the commands or queries of one name, on any
-- node. A node writes all of its own at once, so a failover costs them until it does so
-- again. Those of a node that stopped refreshing nodes.seen_at do not count.
CREATE UNLOGGED TABLE request_handlers (
    -- Generated by the node, one per handler's connection.
    connection text NOT NULL,
    kind       text NOT NULL CHECK (kind IN ('command', 'query')),
    name       text NOT NULL,
    -- Not a reference to contexts: a client may connect under any context name.
    context    text NOT NULL,
    client_id  text NOT NULL,
    component  text NOT NULL,
    load       integer NOT NULL,
    -- The node holding the connection, and where the other nodes reach it.
    node       text NOT NULL,
    endpoint   text NOT NULL,
    PRIMARY KEY (connection, kind, name)
);

CREATE INDEX request_handlers_by_node ON request_handlers (node);

-- One event processor as one connection last reported it.
CREATE UNLOGGED TABLE processor_instances (
    stream_id   text NOT NULL REFERENCES platform_clients (id) ON DELETE CASCADE,
    processor   text NOT NULL,
    token_store text NOT NULL,
    -- The status as the client sent it, opaque to the database.
    info        bytea NOT NULL,
    reported_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (stream_id, processor)
) WITH (fillfactor = 70);

-- An instruction for the client of one platform connection, written by the node that was
-- asked for it and delivered by the node that holds the connection. The node that asked
-- removes its rows when it stops waiting.
CREATE UNLOGGED TABLE processor_instructions (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- What the client's answer names. Shared by the rows of one request; empty if the client
    -- is not to answer.
    instruction_id text NOT NULL,
    stream_id      text NOT NULL REFERENCES platform_clients (id) ON DELETE CASCADE,
    -- The instruction as it is sent, opaque to the database.
    body           bytea NOT NULL,
    -- Whether someone waits for the client's answer.
    awaited        boolean NOT NULL,
    sent           boolean NOT NULL DEFAULT false,
    -- The client's answer, once it gave one.
    outcome        text CHECK (outcome IN ('success', 'accepted', 'failure')),
    error_code     text NOT NULL DEFAULT '',
    error_message  text NOT NULL DEFAULT '',
    created_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX processor_instructions_stream ON processor_instructions (stream_id);
CREATE INDEX processor_instructions_instruction ON processor_instructions (instruction_id);

-- The load balancing strategy an event processor is rebalanced with on its own. Unlike what
-- clients report, this is a setting and is kept: an ordinary table.
CREATE TABLE processor_balancing (
    context        text NOT NULL REFERENCES contexts (name) ON DELETE CASCADE,
    processor      text NOT NULL,
    token_store    text NOT NULL,
    strategy       text NOT NULL,
    -- When the processor is to be rebalanced, set when its instances change and cleared by
    -- the node that takes the run.
    balance_due_at timestamptz,
    -- Until when the node that took the last run may be at it; none once the run is over. A
    -- run that is not over by then is due again.
    run_until      timestamptz,
    -- Incremented when a node takes a run, so that one that is late does not end the next.
    run            bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (context, processor, token_store)
);
CREATE INDEX processor_balancing_due ON processor_balancing (balance_due_at) WHERE balance_due_at IS NOT NULL;
