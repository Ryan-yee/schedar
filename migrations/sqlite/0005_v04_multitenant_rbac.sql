-- Schedar v0.4 namespace-scoped RBAC on API keys (SQLite)
ALTER TABLE api_keys ADD COLUMN namespaces TEXT NOT NULL DEFAULT '[]';
