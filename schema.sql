-- PayRail schema. Safe to run more than once.
CREATE TABLE IF NOT EXISTS accounts (
    account_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name       TEXT   NOT NULL UNIQUE,
    balance    BIGINT NOT NULL CHECK (balance >= 0)
);

-- Upgrade for databases created before account names were unique: add the constraint if it is missing, but refuse (loudly) if
-- duplicate names exist, instead of discarding or merging anyone's money.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'accounts'::regclass AND contype = 'u') THEN
        IF EXISTS (SELECT 1 FROM accounts GROUP BY name HAVING COUNT(*) > 1) THEN
            RAISE EXCEPTION 'accounts has duplicate names; resolve them by hand, then run schema.sql again';
        END IF;
        ALTER TABLE accounts ADD CONSTRAINT accounts_name_key UNIQUE (name);
    END IF;
END $$;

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

-- Webhooks: merchants register an endpoint; each successful payment queues one event per active endpoint.
CREATE TABLE IF NOT EXISTS webhook_endpoints (
    endpoint_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    url         TEXT        NOT NULL,
    secret      TEXT        NOT NULL,
    active      BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The outbox. Rows are written in the SAME transaction as the payment, so an event exists if and only if the payment does.
CREATE TABLE IF NOT EXISTS webhook_events (
    event_id        BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payment_id      BIGINT      NOT NULL REFERENCES payments (payment_id),
    endpoint_id     BIGINT      NOT NULL REFERENCES webhook_endpoints (endpoint_id),
    event_type      TEXT        NOT NULL,
    payload         JSONB       NOT NULL,
    status          TEXT        NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered', 'failed')),
    attempts        INTEGER     NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error      TEXT,
    delivered_at    TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_webhook_due ON webhook_events (next_attempt_at) WHERE status = 'pending';

-- Deferred credits (opt-in, PAYRAIL_DEFERRED_CREDITS=1): a payment inserts a credit here instead of updating the receiver's
-- balance row, so many payments to one receiver do not queue on one row lock. fold_credits() merges them into balances in batches.
-- Money is conserved as: SUM(accounts.balance) + SUM(pending_credits.amount).
CREATE TABLE IF NOT EXISTS pending_credits (
    credit_id  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account_id BIGINT NOT NULL,   -- accounts are never deleted, so no foreign key (it would also block TRUNCATE in tests)
    amount     BIGINT NOT NULL CHECK (amount > 0)
);
CREATE INDEX IF NOT EXISTS pending_credits_account ON pending_credits (account_id);
