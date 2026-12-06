-- PayRail schema. Safe to run more than once.
CREATE TABLE IF NOT EXISTS accounts (
    account_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name       TEXT   NOT NULL UNIQUE,
    balance    BIGINT NOT NULL CHECK (balance >= 0)
);

-- One row per successful payment. idempotency_key (optional, unique) lets a client safely retry a request.
CREATE TABLE IF NOT EXISTS payments (
    payment_id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    idempotency_key TEXT UNIQUE,
    request_hash    TEXT        NOT NULL,
    sender          TEXT        NOT NULL,
    receiver        TEXT        NOT NULL,
    amount          BIGINT      NOT NULL CHECK (amount > 0),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
