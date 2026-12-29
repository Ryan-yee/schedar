# Schedar Benchmark Suite

`schedar-bench` measures Schedar's core scheduling math, storage throughput, DAG workflow engine performance, and end-to-end gRPC dispatch latency using zero extra external dependencies.

## Suites

| Suite | What It Measures |
| --- | --- |
| `core` | `next_fire_time` (UTC & `America/New_York` DST), `validate_dag` + `dag_checksum` on large layered DAGs, and template rendering + edge expression evaluation. |
| `storage` | `trigger_job_manual`, `claim_due_jobs` + `fire_job_schedule`, and full `claim_ready_tasks_for_worker → mark_task_started → complete_task_attempt` throughput. |
| `dag` | Large layered DAG expansion (`trigger_workflow_manual`), fan-out/fan-in completion cascade, and declarative `dynamic_map` sliding concurrency window (`split → map_items → reduce`). |
| `e2e` | In-process `SchedulerService` + gRPC server + 16-slot `schedar-sdk` worker measuring one-shot schedule trigger lag (`created_at - scheduled_time`), dispatch latency (`started_at - created_at`), and round-trip throughput. |

## Usage

Run all suites with default temporary SQLite backend:

```bash
# Quick smoke profile
cargo bench -p schedar-bench -- --scale quick

# Standard profile (default)
cargo bench -p schedar-bench -- --scale standard

# Large stress profile
cargo bench -p schedar-bench -- --scale large
```

Run a single suite with JSON output:

```bash
cargo bench -p schedar-bench -- --suite core --scale quick --json
cargo bench -p schedar-bench -- --suite dag --scale standard --json
```

Benchmark against PostgreSQL:

```bash
cargo bench -p schedar-bench -- \
  --suite storage \
  --scale standard \
  --database-url "postgres://schedar:schedar@127.0.0.1:5432/schedar"
```

You can also pass the database URL via `SCHEDAR_BENCH_DATABASE_URL`.

## Options

| Flag | Default | Description |
| --- | --- | --- |
| `--suite <all\|core\|storage\|dag\|e2e>` | `all` | Benchmark suite to run. |
| `--scale <quick\|standard\|large>` | `standard` | Workload size preset. |
| `--database-url <URL>` | Temp SQLite file | Target database URL (`sqlite:...` or `postgres://...`). |
| `--json` | `false` | Emit structured JSON report instead of an ASCII table. |

## Scale Presets

| Preset | Cron Iters | Layered DAG (validate / DB) | Storage Jobs | `dynamic_map` | E2E Schedule / Dispatch |
| --- | ---: | --- | ---: | --- | --- |
| `quick` | 2,000 | 5×10 (50 nodes) | 40 | 20 items (conc 4) | 8 / 20 |
| `standard` | 10,000 | 10×20 (200 nodes) | 150 | 60 items (conc 10) | 20 / 60 |
| `large` | 50,000 | 10×50 (500 nodes) | 500 | 200 items (conc 20) | 40 / 150 |
