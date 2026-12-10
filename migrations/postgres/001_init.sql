-- Teams own budgets, limits and policies. API keys are stored only as SHA-256 hashes.
CREATE TABLE IF NOT EXISTS teams (
    id                  uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name                text NOT NULL UNIQUE,
    monthly_budget_usd  double precision CHECK (monthly_budget_usd IS NULL OR monthly_budget_usd >= 0),
    rpm                 integer CHECK (rpm IS NULL OR rpm > 0),
    tpm                 integer CHECK (tpm IS NULL OR tpm > 0),
    pii_mode            text NOT NULL DEFAULT 'redact' CHECK (pii_mode IN ('off', 'redact', 'block')),
    cache_enabled       boolean NOT NULL DEFAULT true,
    allowed_models      text[],
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS api_keys (
    id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    team_id      uuid NOT NULL REFERENCES teams(id) ON DELETE CASCADE,
    name         text NOT NULL,
    key_hash     text NOT NULL UNIQUE,
    key_prefix   text NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    revoked_at   timestamptz
);

CREATE INDEX IF NOT EXISTS api_keys_team_idx ON api_keys (team_id);
