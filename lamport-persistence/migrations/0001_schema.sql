-- The schema of the PostgreSQL engine.

-- Clients know a context by its name. Stored rows reference its identifier, so a context that is created
-- again under the name of a deleted one starts empty.
CREATE TABLE contexts (
    id   bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text   NOT NULL UNIQUE
);
