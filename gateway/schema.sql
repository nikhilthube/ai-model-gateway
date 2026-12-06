CREATE TABLE IF NOT EXISTS tenants (
    id text PRIMARY KEY,
    budget bigint NOT NULL CHECK (budget >= 0),
    spent bigint NOT NULL DEFAULT 0 CHECK (spent >= 0),
    reserved bigint NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    rpm integer NOT NULL CHECK (rpm > 0)
);

CREATE TABLE IF NOT EXISTS api_keys (
    id uuid PRIMARY KEY,
    tenant text NOT NULL REFERENCES tenants(id),
    digest bytea UNIQUE NOT NULL,
    revoked boolean NOT NULL DEFAULT false
);

CREATE TABLE IF NOT EXISTS requests (
    id uuid PRIMARY KEY,
    tenant text NOT NULL REFERENCES tenants(id),
    reserved bigint NOT NULL CHECK (reserved >= 0),
    charged bigint CHECK (charged >= 0),
    settled_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS attempts (
    request_id uuid REFERENCES requests(id),
    provider text NOT NULL,
    ceiling bigint NOT NULL CHECK (ceiling >= 0),
    charged bigint CHECK (charged >= 0),
    PRIMARY KEY (request_id, provider)
);

CREATE INDEX IF NOT EXISTS requests_pending ON requests (created_at) WHERE settled_at IS NULL;
