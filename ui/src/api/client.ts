import type {
  Execution,
  ExecutionDetail,
  Job,
  JobPayload,
  ListResponse,
  LogChunk,
  Namespace,
  StatsResponse,
  Worker,
} from '../types/api';

class ApiError extends Error {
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
  getAttemptLogs: (id: string, afterSeq = 0, limit = 500) =>
    apiRequest<ListResponse<LogChunk>>(
      `api/v1/attempts/${encodeURIComponent(id)}/logs?after_seq=${encodeURIComponent(afterSeq)}&limit=${encodeURIComponent(limit)}`
    ),
  listWorkers: () => apiRequest<ListResponse<Worker>>('api/v1/workers'),
};

export function openAttemptLogStream(attemptId: string, afterSeq: number): EventSource {
  const url = `./api/v1/attempts/${encodeURIComponent(attemptId)}/logs/stream?after_seq=${encodeURIComponent(afterSeq)}`;
  return new EventSource(url);
}
