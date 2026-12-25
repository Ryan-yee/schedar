export type ViewId = 'overview' | 'jobs' | 'executions' | 'workers' | 'security';
export type Role = 'viewer' | 'operator' | 'admin';

export type ScheduleKind = 'cron' | 'once' | 'none';
export type MisfirePolicy = 'ignore' | 'fire_once' | 'fire_all';
export type ConcurrencyPolicy = 'allow' | 'forbid' | 'replace' | 'queue';
export type DispatchMode = 'normal' | 'broadcast' | 'shard';
export type ExecutorType = 'shell' | 'http';
export type ExecutionStatus =
  | 'pending'
  | 'running'
  | 'canceling'
  | 'succeeded'
  | 'failed'
  | 'canceled'
  | 'timed_out'
  | 'skipped';
export type TaskInstanceStatus =
  | 'blocked'
  | 'ready'
  | 'dispatched'
  | 'running'
  | 'retry_wait'
  | 'succeeded'
  | 'failed'
  | 'canceled'
  | 'timed_out'
  | 'skipped';
export type TaskAttemptStatus =
  | 'dispatched'
  | 'running'
  | 'succeeded'
  | 'failed'
  | 'timed_out'
  | 'canceled'
  | 'lost';
export type WorkerStatus = 'online' | 'draining' | 'offline';
export type LogStream = 'stdout' | 'stderr' | 'system';
export type LogStreamFilter = 'all' | LogStream;

export interface ListResponse<T> {
  items: T[];
}

export interface StatsResponse {
  namespaces: number;
  jobs_total: number;
  jobs_enabled: number;
  workers_online: number;
  executions_running: number;
  executions_last_24h: {
    succeeded: number;
    failed: number;
    canceled: number;
  };
}

export interface Namespace {
  id: string;
  name: string;
  description: string;
  created_at: string;
  updated_at: string;
}

export interface Job {
  id: string;
  namespace_id: string;
  name: string;
  description: string;
  enabled: boolean;
  schedule_kind: ScheduleKind;
  cron_expr: string | null;
  timezone: string;
  run_at: string | null;
  next_fire_at: string | null;
  misfire_policy: MisfirePolicy;
  misfire_grace_ms: number;
  max_misfire_catchup: number;
  concurrency_policy: ConcurrencyPolicy;
  executor_type: ExecutorType;
  executor_config: Record<string, unknown>;
  secret_refs?: string[];
  dispatch_mode: DispatchMode;
  shard_total: number;
  target_group: string;
  target_tags: string[];
  timeout_ms: number;
  max_attempts: number;
  retry_backoff_ms: number;
  last_fired_at: string | null;
  created_at: string;
  updated_at: string;
}

export interface JobPayload {
  namespace: string;
  name: string;
  description: string;
  enabled: boolean;
  schedule_kind: ScheduleKind;
  cron_expr: string | null;
  timezone: string;
  run_at: string | null;
  misfire_policy: MisfirePolicy;
  misfire_grace_ms: number;
  max_misfire_catchup: number;
  concurrency_policy: ConcurrencyPolicy;
  executor_type: ExecutorType;
  executor_config: Record<string, unknown>;
  secret_refs?: string[];
  dispatch_mode: DispatchMode;
  shard_total: number;
  target_group: string;
  target_tags: string[];
  timeout_ms: number;
  max_attempts: number;
  retry_backoff_ms: number;
}

export interface Execution {
  id: string;
  namespace_id: string;
  target_kind: string;
  target_id: string;
  trigger_kind: string;
  scheduled_time: string | null;
  status: ExecutionStatus;
  error_message: string | null;
  started_at: string | null;
  finished_at: string | null;
  created_at: string;
  updated_at: string;
}

export interface TaskInstance {
  id: string;
  execution_id: string;
  node_key: string;
  task_role: string;
  shard_index: number;
  shard_total: number;
  pinned_worker_id: string | null;
  executor_type: string;
  target_group: string;
  status: TaskInstanceStatus;
  attempt_count: number;
  max_attempts: number;
  error_code: string | null;
  error_message: string | null;
  started_at: string | null;
  finished_at: string | null;
}

export interface TaskAttempt {
  id: string;
  task_instance_id: string;
  execution_id: string;
  attempt_no: number;
  worker_id: string | null;
  status: TaskAttemptStatus;
  exit_code: number | null;
  error_code: string | null;
  error_message: string | null;
  log_bytes: number;
  log_truncated: boolean;
  dispatched_at: string | null;
  started_at: string | null;
  finished_at: string | null;
}

export interface ExecutionDetail {
  execution: Execution;
  tasks: TaskInstance[];
  attempts: TaskAttempt[];
}

export interface LogChunk {
  seq: number;
  stream: LogStream;
  ts: string | null;
  text: string;
}

export interface Worker {
  id: string;
  worker_key: string;
  worker_group: string;
  tags: string[];
  executors: string[];
  used_slots: number;
  max_slots: number;
  status: WorkerStatus;
  last_heartbeat_at: string;
}

export type ThemeMode = 'dark' | 'light';
export type ToastKind = 'success' | 'error' | 'info';

export interface ToastItem {
  id: number;
  message: string;
  kind: ToastKind;
}

export type SseStateMode = 'idle' | 'connecting' | 'live' | 'error';

export type ConnectionState = 'connecting' | 'ok' | 'err';

export interface AuthMeResponse {
  actor: string;
  role: Role;
  auth_enabled: boolean;
  secrets_enabled: boolean;
}

export interface SecretMetadata {
  id: string;
  namespace_id: string;
  name: string;
  description: string;
  key_version: number;
  created_at: string;
  updated_at: string;
}

export interface ApiKey {
  id: string;
  name: string;
  key_prefix: string;
  role: Role;
  enabled: boolean;
  created_by: string;
  last_used_at: string | null;
  expires_at: string | null;
  created_at: string;
}

export interface CreateApiKeyResponse {
  api_key: ApiKey;
  token: string;
}

export interface AuditLog {
  id: string;
  namespace_id: string | null;
  actor: string;
  role: Role;
  action: string;
  resource_type: string;
  resource_id: string | null;
  detail_json: Record<string, unknown>;
  created_at: string;
}
