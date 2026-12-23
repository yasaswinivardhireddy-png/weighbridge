-- Money needs transactions, so budgets, grants and running queries live in PostgreSQL.

CREATE TABLE team_budgets (
    team            text PRIMARY KEY,
    daily_bytes     bigint NOT NULL CHECK (daily_bytes >= 0),
    per_query_bytes bigint NOT NULL CHECK (per_query_bytes >= 0)
);

CREATE TABLE daily_usage (
    team           text   NOT NULL REFERENCES team_budgets,
    day            date   NOT NULL,
    reserved_bytes bigint NOT NULL DEFAULT 0 CHECK (reserved_bytes >= 0),
    billed_bytes   bigint NOT NULL DEFAULT 0 CHECK (billed_bytes >= 0),
    PRIMARY KEY (team, day)
);

CREATE TABLE query_runs (
    id              uuid PRIMARY KEY,
    team            text        NOT NULL REFERENCES team_budgets,
    username        text        NOT NULL,
    day             date        NOT NULL,
    sql             text        NOT NULL,
    status          text        NOT NULL CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED')),
    estimated_bytes bigint      NOT NULL,
    billed_bytes    bigint,
    error           text,
    audit           jsonb       NOT NULL,
    started_at      timestamptz NOT NULL,
    finished_at     timestamptz
);

CREATE INDEX query_runs_unfinished ON query_runs (started_at) WHERE status = 'RUNNING';

CREATE TABLE column_grants (
    id         uuid PRIMARY KEY,
    team       text        NOT NULL,
    policy_tag text        NOT NULL,
    reason     text        NOT NULL,
    granted_by text        NOT NULL,
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    revoked_at timestamptz,
    CHECK (expires_at > created_at)
);

CREATE INDEX column_grants_active ON column_grants (team, policy_tag) WHERE revoked_at IS NULL;
