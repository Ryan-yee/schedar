# GitOps & Declarative Configuration

Schedar supports version-controlled, declarative resource management using `schedar.dev/v1` YAML, TOML, or JSON manifests together with `schedarctl apply`, `schedarctl diff`, and `schedarctl export`.

## Managed Resources

Every declarative resource is uniquely identified by `(kind, namespace, name)` — no database UUIDs are needed in Git.

| Kind | Description | Portable References |
|---|---|---|
| `Namespace` | Optional namespace declaration (never auto-pruned) | `metadata.name` |
| `Job` | Scheduled or manual task definition | `secret_refs: [...]` |
| `Workflow` | DAG workflow definition (`dag.nodes` / `dag.edges`) | `secret_refs: [...]` |
| `AlertChannel` | Outbound notification channel (`webhook`, `feishu`, `slack`, `dingtalk`) | write-only `config.secret` |
| `WebhookTrigger` | Inbound HTTP webhook trigger | `target: { kind, name }` |
| `WorkflowTrigger` | Cross-workflow terminal event trigger | `source: { kind, name }`, `target_workflow: <name>` |

> Runtime/server-managed fields (`id`, `created_at`, `updated_at`, `next_fire_at`, `last_fired_at`, `active_version`, `token_prefix`, etc.) are automatically omitted on export and ignored during diff.

## Examples

- Multi-document YAML: [`examples/gitops/sample-stack.yaml`](../examples/gitops/sample-stack.yaml)
- TOML bundle: [`examples/gitops/sample-stack.toml`](../examples/gitops/sample-stack.toml)

## CLI Commands

### `schedarctl diff`
Preview configuration drift without performing any writes (safe to run with a namespace-scoped `viewer` token).

```bash
schedarctl diff -f manifests/ -R -n analytics
schedarctl diff -f manifests/ -R -n analytics --exit-code --json
```

Exit codes with `--exit-code`:
- `0`: no drift detected
- `2`: drift detected
- `1`: validation or API error

### `schedarctl apply`
Validate all manifests (cron expressions, DAG acyclicity, trigger references), then reconcile in strict dependency order: `Namespace` → `Job` → `Workflow` → `AlertChannel` → `WebhookTrigger` → `WorkflowTrigger`.

```bash
# Preview only (read-only)
schedarctl apply -f manifests/ -R -n analytics --dry-run

# Reconcile changes
schedarctl apply -f manifests/ -R -n analytics

# Reconcile and delete orphaned resources in reverse dependency order
schedarctl apply -f manifests/ -R -n analytics --prune
```

Updating a `WebhookTrigger` is performed in-place (`PUT /api/v1/triggers/webhooks/{id}`), preserving the existing invoke URL token.

### `schedarctl export`
Export live cluster resources into portable Git-ready manifests (secrets are stripped and UUID references are converted back to names).

```bash
# Single YAML file
schedarctl export -n analytics -o analytics.yaml

# TOML bundle
schedarctl export -n analytics --format toml -o analytics.toml

# Split into jobs/, workflows/, alerts/, triggers/
schedarctl export -n analytics --split -o manifests/analytics/
```

## Secret Handling

- **`Secret` values are never stored in manifests**: manage them via `schedarctl secrets set` and reference names with `secret_refs`.
- **Environment variable interpolation**: `${VAR}` (required) and `${VAR:-default}` (optional) are expanded before parsing; use `$$` for a literal `$`. Workflow `{{ ... }}` templates are left untouched. Pass `--no-env-subst` to disable expansion.
- **Write-only secret preservation**: omitting `config.secret` (or `signing_secret`) preserves the existing server-side value with **zero drift**. When explicitly provided in a manifest, diffs always redact the value as `<redacted>` / `<updated>`.

## CI/CD Integration (GitHub Actions)

```yaml
name: Schedar GitOps
on:
  pull_request:
    paths: ["manifests/**"]
  push:
    branches: ["main"]
    paths: ["manifests/**"]

jobs:
  diff:
    if: github.event_name == 'pull_request'
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - env:
          SCHEDAR_SERVER: https://schedar.example.com
          SCHEDAR_API_TOKEN: ${{ secrets.SCHEDAR_VIEWER_TOKEN }}
        run: schedarctl diff -f manifests/ -R -n analytics

  apply:
    if: github.event_name == 'push'
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - env:
          SCHEDAR_SERVER: https://schedar.example.com
          SCHEDAR_API_TOKEN: ${{ secrets.SCHEDAR_ADMIN_TOKEN }}
          FEISHU_WEBHOOK_URL: ${{ secrets.FEISHU_WEBHOOK_URL }}
          FEISHU_SIGNING_SECRET: ${{ secrets.FEISHU_SIGNING_SECRET }}
        run: schedarctl apply -f manifests/ -R -n analytics
```

## RBAC Recommendations

- **PR Diff / Drift Patrol**: use a namespace-scoped `viewer` API key (or OIDC token).
- **Main Branch Apply**: use a namespace-scoped `admin` API key. Global admin is only required when creating new `Namespace` resources.
