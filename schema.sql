-- PayRail schema. Safe to run more than once.
CREATE TABLE IF NOT EXISTS accounts (
    account_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name       TEXT   NOT NULL UNIQUE,
    balance    BIGINT NOT NULL CHECK (balance >= 0)
);
