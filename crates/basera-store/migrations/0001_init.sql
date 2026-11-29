-- Current state of every object. Platform-scoped objects use tenant = ''.
CREATE TABLE resources (
    tenant           TEXT    NOT NULL,
    api_group        TEXT    NOT NULL,
    kind             TEXT    NOT NULL,
    name             TEXT    NOT NULL,
    uid              TEXT    NOT NULL UNIQUE,
    api_version      TEXT    NOT NULL,
    generation       INTEGER NOT NULL,
    resource_version INTEGER NOT NULL,
    spec             TEXT    NOT NULL,
    status           TEXT    NOT NULL,
    labels           TEXT    NOT NULL,
    created_at       TEXT    NOT NULL,
    updated_at       TEXT    NOT NULL,
    PRIMARY KEY (tenant, api_group, kind, name)
);

CREATE INDEX idx_resources_kind ON resources (api_group, kind);

-- The journal. seq is the global order and every write's resourceVersion; object_seq is
-- gapless per uid. Rows outlive their object so a deleted agent's history stays auditable.
CREATE TABLE events (
    seq        INTEGER PRIMARY KEY,
    tenant     TEXT    NOT NULL,
    api_group  TEXT    NOT NULL,
    kind       TEXT    NOT NULL,
    name       TEXT    NOT NULL,
    uid        TEXT    NOT NULL,
    object_seq INTEGER NOT NULL,
    type       TEXT    NOT NULL,
    principal  TEXT    NOT NULL,
    payload    TEXT    NOT NULL,
    at         TEXT    NOT NULL,
    UNIQUE (uid, object_seq)
);

CREATE INDEX idx_events_kind_seq ON events (api_group, kind, seq);

CREATE TRIGGER events_no_update BEFORE UPDATE ON events
BEGIN
    SELECT RAISE(ABORT, 'journal is append-only');
END;

CREATE TRIGGER events_no_delete BEFORE DELETE ON events
BEGIN
    SELECT RAISE(ABORT, 'journal is append-only');
END;
