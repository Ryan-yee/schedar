import type {
  AlertChannel,
  AlertChannelPayload,
  AlertDelivery,
  ApiKey,
  AuditLog,
  AuthMeResponse,
  Backfill,
  CreateApiKeyResponse,
  CreateBackfillPayload,
  CreateWebhookTriggerPayload,
  CreateWebhookTriggerResponse,
  CreateWorkflowTriggerPayload,
  Execution,
  ExecutionDetail,
  Job,
  JobPayload,
  ListResponse,
  LogChunk,
  LogStream,
  Namespace,
  OidcConfigResponse,
  RerunExecutionPayload,
  Role,
  SecretMetadata,
  StatsResponse,
  TestAlertChannelResponse,
  WebhookTrigger,
  Worker,
  Workflow,
  WorkflowDetail,
  WorkflowPayload,
  WorkflowTrigger,
  WorkflowVersion,
} from '../types/api';

const TOKEN_KEY = 'schedar_api_token';

export function getStoredToken(): string {
  return localStorage.getItem(TOKEN_KEY) || '';
}

export function setStoredToken(token: string) {
  const trimmed = token.trim();
  if (trimmed) localStorage.setItem(TOKEN_KEY, trimmed);
  else localStorage.removeItem(TOKEN_KEY);
}

export class ApiError extends Error {
  status: number;

  constructor(message: string, status: number) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
  }
}

async function apiRequest<T>(path: string, options: RequestInit = {}): Promise<T> {
  const url = path.startsWith('./') ? path : `./${path.replace(/^\/+/, '')}`;
  const headers = new Headers(options.headers);
  if (options.body !== undefined && !headers.has('Content-Type')) {
    headers.set('Content-Type', 'application/json');
  }
  const token = getStoredToken();
  if (token && !headers.has('Authorization')) {
    headers.set('Authorization', `Bearer ${token}`);
  }

  const res = await fetch(url, { ...options, headers });
  const text = await res.text();
  let data: unknown = null;
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = { raw: text };
    }
  }

  if (!res.ok) {
    const obj = data && typeof data === 'object' ? (data as Record<string, unknown>) : null;
    const rawMsg = obj?.error ?? obj?.message ?? obj?.detail ?? `${res.status} ${res.statusText}`;
    const msg = typeof rawMsg === 'string' ? rawMsg : JSON.stringify(rawMsg);
    throw new ApiError(msg, res.status);
  }

  return data as T;
}

export const api = {
  authMe: () => apiRequest<AuthMeResponse>('api/v1/auth/me'),
  oidcConfig: () => apiRequest<OidcConfigResponse>('api/v1/auth/oidc/config'),
  stats: () => apiRequest<StatsResponse>('api/v1/stats'),
  namespaces: () => apiRequest<ListResponse<Namespace>>('api/v1/namespaces'),
  listJobs: (namespace: string) =>
    apiRequest<ListResponse<Job>>(`api/v1/jobs?namespace=${encodeURIComponent(namespace)}`),
  createJob: (payload: JobPayload) =>
    apiRequest<Job>('api/v1/jobs', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  updateJob: (id: string, payload: JobPayload) =>
    apiRequest<Job>(`api/v1/jobs/${encodeURIComponent(id)}`, {
      method: 'PUT',
      body: JSON.stringify(payload),
    }),
  deleteJob: (id: string) =>
    apiRequest<void>(`api/v1/jobs/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  enableJob: (id: string) =>
    apiRequest<Job>(`api/v1/jobs/${encodeURIComponent(id)}/enable`, { method: 'POST' }),
  disableJob: (id: string) =>
    apiRequest<Job>(`api/v1/jobs/${encodeURIComponent(id)}/disable`, { method: 'POST' }),
  triggerJob: (id: string, params: Record<string, unknown> = {}) =>
    apiRequest<Execution>(`api/v1/jobs/${encodeURIComponent(id)}/trigger`, {
      method: 'POST',
      body: JSON.stringify({ params }),
    }),
  listExecutions: (namespace: string, limit = 50) =>
    apiRequest<ListResponse<Execution>>(
      `api/v1/executions?namespace=${encodeURIComponent(namespace)}&limit=${encodeURIComponent(limit)}`
    ),
  getExecution: (id: string) =>
    apiRequest<ExecutionDetail>(`api/v1/executions/${encodeURIComponent(id)}`),
  cancelExecution: (id: string) =>
    apiRequest<{ execution: Execution }>(`api/v1/executions/${encodeURIComponent(id)}/cancel`, {
      method: 'POST',
    }),
  getAttemptLogs: (
    id: string,
    afterSeq = 0,
    limit = 500,
    opts?: { q?: string; stream?: LogStream }
  ) => {
    const params = new URLSearchParams({
      after_seq: String(afterSeq),
      limit: String(limit),
    });
    if (opts?.q?.trim()) params.set('q', opts.q.trim());
    if (opts?.stream) params.set('stream', opts.stream);
    return apiRequest<ListResponse<LogChunk>>(
      `api/v1/attempts/${encodeURIComponent(id)}/logs?${params.toString()}`
    );
  },
  listWorkers: () => apiRequest<ListResponse<Worker>>('api/v1/workers'),
  listSecrets: (namespace: string) =>
    apiRequest<ListResponse<SecretMetadata>>(
      `api/v1/secrets?namespace=${encodeURIComponent(namespace)}`
    ),
  upsertSecret: (payload: { namespace: string; name: string; value: string; description: string }) =>
    apiRequest<SecretMetadata>('api/v1/secrets', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  deleteSecret: (namespace: string, name: string) =>
    apiRequest<void>(
      `api/v1/secrets/${encodeURIComponent(name)}?namespace=${encodeURIComponent(namespace)}`,
      { method: 'DELETE' }
    ),
  listApiKeys: () => apiRequest<ListResponse<ApiKey>>('api/v1/api-keys'),
  createApiKey: (payload: { name: string; role: Role; namespaces?: string[] }) =>
    apiRequest<CreateApiKeyResponse>('api/v1/api-keys', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  revokeApiKey: (id: string) =>
    apiRequest<void>(`api/v1/api-keys/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  listAuditLogs: (namespace: string, limit = 100) =>
    apiRequest<ListResponse<AuditLog>>(
      `api/v1/audit-logs?namespace=${encodeURIComponent(namespace)}&limit=${encodeURIComponent(limit)}`
    ),
  listAlertChannels: (namespace: string) =>
    apiRequest<ListResponse<AlertChannel>>(
      `api/v1/alerts/channels?namespace=${encodeURIComponent(namespace)}`
    ),
  createAlertChannel: (payload: AlertChannelPayload) =>
    apiRequest<AlertChannel>('api/v1/alerts/channels', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  updateAlertChannel: (id: string, payload: Partial<AlertChannelPayload>) =>
    apiRequest<AlertChannel>(`api/v1/alerts/channels/${encodeURIComponent(id)}`, {
      method: 'PUT',
      body: JSON.stringify(payload),
    }),
  deleteAlertChannel: (id: string) =>
    apiRequest<void>(`api/v1/alerts/channels/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  testAlertChannel: (id: string) =>
    apiRequest<TestAlertChannelResponse>(`api/v1/alerts/channels/${encodeURIComponent(id)}/test`, {
      method: 'POST',
    }),
  listAlertDeliveries: (namespace: string, limit = 100) =>
    apiRequest<ListResponse<AlertDelivery>>(
      `api/v1/alerts/deliveries?namespace=${encodeURIComponent(namespace)}&limit=${encodeURIComponent(limit)}`
    ),
  listWorkflows: (namespace: string) =>
    apiRequest<ListResponse<Workflow>>(
      `api/v1/workflows?namespace=${encodeURIComponent(namespace)}`
    ),
  getWorkflow: (id: string) =>
    apiRequest<WorkflowDetail>(`api/v1/workflows/${encodeURIComponent(id)}`),
  createWorkflow: (payload: WorkflowPayload) =>
    apiRequest<WorkflowDetail>('api/v1/workflows', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  updateWorkflow: (id: string, payload: Partial<WorkflowPayload>) =>
    apiRequest<WorkflowDetail>(`api/v1/workflows/${encodeURIComponent(id)}`, {
      method: 'PUT',
      body: JSON.stringify(payload),
    }),
  deleteWorkflow: (id: string) =>
    apiRequest<void>(`api/v1/workflows/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  listWorkflowVersions: (id: string) =>
    apiRequest<ListResponse<WorkflowVersion>>(
      `api/v1/workflows/${encodeURIComponent(id)}/versions`
    ),
  enableWorkflow: (id: string) =>
    apiRequest<Workflow>(`api/v1/workflows/${encodeURIComponent(id)}/enable`, { method: 'POST' }),
  disableWorkflow: (id: string) =>
    apiRequest<Workflow>(`api/v1/workflows/${encodeURIComponent(id)}/disable`, { method: 'POST' }),
  triggerWorkflow: (id: string, params: Record<string, unknown> = {}) =>
    apiRequest<Execution>(`api/v1/workflows/${encodeURIComponent(id)}/trigger`, {
      method: 'POST',
      body: JSON.stringify({ params }),
    }),
  rerunExecution: (id: string, payload: RerunExecutionPayload) =>
    apiRequest<Execution>(`api/v1/executions/${encodeURIComponent(id)}/rerun`, {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  listBackfills: (namespace: string) =>
    apiRequest<ListResponse<Backfill>>(
      `api/v1/backfills?namespace=${encodeURIComponent(namespace)}`
    ),
  getBackfill: (id: string) => apiRequest<Backfill>(`api/v1/backfills/${encodeURIComponent(id)}`),
  createBackfill: (payload: CreateBackfillPayload) =>
    apiRequest<Backfill>('api/v1/backfills', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  cancelBackfill: (id: string) =>
    apiRequest<Backfill>(`api/v1/backfills/${encodeURIComponent(id)}/cancel`, { method: 'POST' }),
  drainWorker: (id: string) =>
    apiRequest<Worker>(`api/v1/workers/${encodeURIComponent(id)}/drain`, { method: 'POST' }),
  resumeWorker: (id: string) =>
    apiRequest<Worker>(`api/v1/workers/${encodeURIComponent(id)}/resume`, { method: 'POST' }),
  listWebhookTriggers: (namespace: string) =>
    apiRequest<ListResponse<WebhookTrigger>>(
      `api/v1/triggers/webhooks?namespace=${encodeURIComponent(namespace)}`
    ),
  createWebhookTrigger: (payload: CreateWebhookTriggerPayload) =>
    apiRequest<CreateWebhookTriggerResponse>('api/v1/triggers/webhooks', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  deleteWebhookTrigger: (id: string) =>
    apiRequest<void>(`api/v1/triggers/webhooks/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  listWorkflowTriggers: (namespace: string) =>
    apiRequest<ListResponse<WorkflowTrigger>>(
      `api/v1/triggers/workflows?namespace=${encodeURIComponent(namespace)}`
    ),
  createWorkflowTrigger: (payload: CreateWorkflowTriggerPayload) =>
    apiRequest<WorkflowTrigger>('api/v1/triggers/workflows', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  deleteWorkflowTrigger: (id: string) =>
    apiRequest<void>(`api/v1/triggers/workflows/${encodeURIComponent(id)}`, { method: 'DELETE' }),
};

export function openAttemptLogStream(attemptId: string, afterSeq: number): EventSource {
  const token = getStoredToken();
  const authParam = token ? `&token=${encodeURIComponent(token)}` : '';
  const url = `./api/v1/attempts/${encodeURIComponent(attemptId)}/logs/stream?after_seq=${encodeURIComponent(afterSeq)}${authParam}`;
  return new EventSource(url);
}
