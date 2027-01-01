-- The schema of the PostgreSQL engine.

-- Clients know a context by its name. The identifier tells a context from a deleted one that had the same name.
CREATE TABLE contexts (
    id   bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text   NOT NULL UNIQUE
);
