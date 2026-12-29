-- Schedar v0.4 namespace-scoped RBAC on API keys (PostgreSQL)
ALTER TABLE api_keys ADD COLUMN IF NOT EXISTS namespaces TEXT[] NOT NULL DEFAULT '{}'::text[];
