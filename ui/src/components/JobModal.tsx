import { type FormEvent, useEffect, useState } from 'react';
import type {
  ConcurrencyPolicy,
  DispatchMode,
  ExecutorType,
  Job,
  JobPayload,
  MisfirePolicy,
  ScheduleKind,
} from '../types/api';
import { toDatetimeLocalValue } from '../utils/format';
import { IconClose } from './Icons';

interface JobModalProps {
  open: boolean;
  namespace: string;
  job: Job | null;
  onSave: (payload: JobPayload, editingId: string | null) => Promise<void>;
  onClose: () => void;
}

const CRON_PRESETS = [
  { label: 'Every min', value: '* * * * *' },
  { label: 'Every 5m', value: '*/5 * * * *' },
  { label: 'Hourly', value: '0 * * * *' },
  { label: 'Daily 02:00', value: '0 2 * * *' },
];

function parseJsonObject(raw: string, label: string): Record<string, unknown> {
  const trimmed = raw.trim();
  if (!trimmed) return {};
  let parsed: unknown;
  try {
    parsed = JSON.parse(trimmed);
  } catch (err) {
    throw new Error(`Invalid JSON in ${label}: ${(err as Error).message}`);
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error(`${label} must be a JSON object.`);
  }
  return parsed as Record<string, unknown>;
}

export function JobModal({ open, namespace, job, onSave, onClose }: JobModalProps) {
  const [name, setName] = useState('');
  const [description, setDescription] = useState('');
  const [scheduleKind, setScheduleKind] = useState<ScheduleKind>('cron');
  const [cronExpr, setCronExpr] = useState('*/5 * * * *');
  const [timezone, setTimezone] = useState('UTC');
  const [runAt, setRunAt] = useState('');
  const [misfirePolicy, setMisfirePolicy] = useState<MisfirePolicy>('fire_once');
  const [misfireGraceMs, setMisfireGraceMs] = useState('60000');
  const [maxMisfireCatchup, setMaxMisfireCatchup] = useState('100');
  const [concurrency, setConcurrency] = useState<ConcurrencyPolicy>('allow');
  const [executorType, setExecutorType] = useState<ExecutorType>('shell');
  const [dispatchMode, setDispatchMode] = useState<DispatchMode>('normal');
  const [shardTotal, setShardTotal] = useState('1');
  const [targetGroup, setTargetGroup] = useState('default');
  const [targetTags, setTargetTags] = useState('');
  const [secretRefs, setSecretRefs] = useState('');
  const [rawMode, setRawMode] = useState(false);
  const [rawConfig, setRawConfig] = useState('{}');

  // Shell fields
  const [shellCommand, setShellCommand] = useState('/bin/sh');
  const [shellWorkingDir, setShellWorkingDir] = useState('');
  const [shellArgs, setShellArgs] = useState('-c\necho "hello schedar"');
  const [shellEnv, setShellEnv] = useState('');

  // HTTP fields
  const [httpMethod, setHttpMethod] = useState('POST');
  const [httpUrl, setHttpUrl] = useState('');
  const [httpHeaders, setHttpHeaders] = useState('');
  const [httpBody, setHttpBody] = useState('');

  // Limits
  const [timeoutMs, setTimeoutMs] = useState('300000');
  const [maxAttempts, setMaxAttempts] = useState('1');
  const [retryBackoffMs, setRetryBackoffMs] = useState('10000');
  const [enabled, setEnabled] = useState(true);

  const [error, setError] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);

  const populateExecutorFields = (type: ExecutorType, cfg: Record<string, unknown>) => {
    if (type === 'http') {
      setHttpMethod(typeof cfg.method === 'string' ? cfg.method : 'POST');
      setHttpUrl(typeof cfg.url === 'string' ? cfg.url : '');
      setHttpHeaders(cfg.headers ? JSON.stringify(cfg.headers, null, 2) : '');
      setHttpBody(
        cfg.body === undefined || cfg.body === null
          ? ''
          : typeof cfg.body === 'string'
            ? cfg.body
            : JSON.stringify(cfg.body, null, 2)
      );
    } else {
      setShellCommand(typeof cfg.command === 'string' ? cfg.command : '');
      setShellArgs(Array.isArray(cfg.args) ? cfg.args.map(String).join('\n') : '');
      setShellWorkingDir(typeof cfg.working_dir === 'string' ? cfg.working_dir : '');
      setShellEnv(cfg.env ? JSON.stringify(cfg.env, null, 2) : '');
    }
  };

  useEffect(() => {
    if (!open) return;
    setError(null);
    setSaving(false);
    setRawMode(false);
    setName(job?.name ?? '');
    setDescription(job?.description ?? '');
    setScheduleKind(job?.schedule_kind ?? 'cron');
    setCronExpr(job?.cron_expr ?? '*/5 * * * *');
    setTimezone(job?.timezone ?? 'UTC');
    setRunAt(job?.run_at ? toDatetimeLocalValue(job.run_at) : '');
    setMisfirePolicy(job?.misfire_policy ?? 'fire_once');
    setMisfireGraceMs(String(job?.misfire_grace_ms ?? 60000));
    setMaxMisfireCatchup(String(job?.max_misfire_catchup ?? 100));
    setConcurrency(job?.concurrency_policy ?? 'allow');
    const execType: ExecutorType = job?.executor_type === 'http' ? 'http' : 'shell';
    setExecutorType(execType);
    const mode: DispatchMode =
      job?.dispatch_mode === 'broadcast' || job?.dispatch_mode === 'shard'
        ? job.dispatch_mode
        : 'normal';
    setDispatchMode(mode);
    setShardTotal(String(Math.max(1, job?.shard_total ?? 1)));
    setTargetGroup(job?.target_group ?? 'default');
    setTargetTags(job ? job.target_tags.join(', ') : '');
    setSecretRefs(job?.secret_refs ? job.secret_refs.join(', ') : '');
    setTimeoutMs(String(job?.timeout_ms ?? 300000));
    setMaxAttempts(String(job?.max_attempts ?? 1));
    setRetryBackoffMs(String(job?.retry_backoff_ms ?? 10000));
    setEnabled(job ? Boolean(job.enabled) : true);

    const cfg = job?.executor_config ?? {
      command: '/bin/sh',
      args: ['-c', 'echo "hello schedar"'],
    };
    setRawConfig(JSON.stringify(cfg, null, 2));
    if (execType === 'http') {
      setShellCommand('');
      setShellArgs('');
      setShellWorkingDir('');
      setShellEnv('');
      populateExecutorFields('http', cfg);
    } else {
      setHttpMethod('POST');
      setHttpUrl('');
      setHttpHeaders('');
      setHttpBody('');
      populateExecutorFields('shell', cfg);
    }
  }, [open, job]);

  if (!open) return null;

  const buildStructuredConfig = (): Record<string, unknown> => {
    if (executorType === 'http') {
      const url = httpUrl.trim();
      if (!url) throw new Error('HTTP URL is required.');
      const cfg: Record<string, unknown> = { method: httpMethod, url };
      const headers = parseJsonObject(httpHeaders, 'HTTP headers');
      if (Object.keys(headers).length > 0) cfg.headers = headers;
      const bodyRaw = httpBody.trim();
      if (bodyRaw) {
        try {
          cfg.body = JSON.parse(bodyRaw);
        } catch {
          cfg.body = bodyRaw;
        }
      }
      return cfg;
    }

    const command = shellCommand.trim();
    if (!command) throw new Error('Shell command is required.');
    const args = shellArgs
      .split('\n')
      .map((line) => line.replace(/\r$/, ''))
      .filter((line) => line.length > 0);
    const cfg: Record<string, unknown> = { command, args };
    if (shellWorkingDir.trim()) cfg.working_dir = shellWorkingDir.trim();
    const env = parseJsonObject(shellEnv, 'Shell env');
    if (Object.keys(env).length > 0) cfg.env = env;
    return cfg;
  };

  const handleToggleRawMode = (checked: boolean) => {
    if (checked) {
      try {
        setRawConfig(JSON.stringify(buildStructuredConfig(), null, 2));
      } catch {
        // Keep current rawConfig text if structured fields are incomplete.
      }
    } else {
      try {
        const parsed = parseJsonObject(rawConfig, 'executor_config');
        populateExecutorFields(executorType, parsed);
      } catch {
        // Keep existing structured fields if raw JSON is invalid.
      }
    }
    setRawMode(checked);
  };

  const handleSubmit = async (ev: FormEvent) => {
    ev.preventDefault();
    setError(null);

    try {
      const trimmedName = name.trim();
      if (!trimmedName) throw new Error('Job name is required.');

      let finalCron: string | null = null;
      let finalRunAt: string | null = null;
      if (scheduleKind === 'cron') {
        finalCron = cronExpr.trim();
        if (!finalCron) throw new Error('Cron expression is required for cron schedules.');
      } else if (scheduleKind === 'once') {
        if (!runAt) throw new Error('Run At timestamp is required for once schedules.');
        const parsed = new Date(runAt);
        if (Number.isNaN(parsed.getTime())) throw new Error('Invalid Run At timestamp.');
        finalRunAt = parsed.toISOString();
      }

      const executorConfig = rawMode
        ? parseJsonObject(rawConfig, 'executor_config')
        : buildStructuredConfig();

      const tags = targetTags
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean);

      const payload: JobPayload = {
        namespace,
        name: trimmedName,
        description: description.trim(),
        enabled,
        schedule_kind: scheduleKind,
        cron_expr: finalCron,
        timezone: timezone.trim() || 'UTC',
        run_at: finalRunAt,
        misfire_policy: misfirePolicy,
        misfire_grace_ms: Math.max(0, Number.parseInt(misfireGraceMs, 10) || 0),
        max_misfire_catchup: Math.max(1, Number.parseInt(maxMisfireCatchup, 10) || 100),
        concurrency_policy: concurrency,
        executor_type: executorType,
        executor_config: executorConfig,
        secret_refs: secretRefs
          .split(',')
          .map((s) => s.trim())
          .filter(Boolean),
        dispatch_mode: dispatchMode,
        shard_total: dispatchMode === 'shard' ? Math.max(1, Number.parseInt(shardTotal, 10) || 1) : 1,
        target_group: targetGroup.trim() || 'default',
        target_tags: tags,
        timeout_ms: Math.max(1000, Number.parseInt(timeoutMs, 10) || 300000),
        max_attempts: Math.max(1, Number.parseInt(maxAttempts, 10) || 1),
        retry_backoff_ms: Math.max(0, Number.parseInt(retryBackoffMs, 10) || 0),
      };

      setSaving(true);
      await onSave(payload, job?.id ?? null);
      onClose();
    } catch (err) {
      setError((err as Error).message);
    } finally {
      setSaving(false);
    }
  };

  return (
    <div
      className="modal-backdrop"
      role="dialog"
      aria-modal="true"
      aria-labelledby="job-modal-title"
      onClick={(ev) => {
        if (ev.target === ev.currentTarget && !saving) onClose();
      }}
    >
      <div className="modal">
        <div className="modal-header">
          <h2 id="job-modal-title">{job ? `Edit Job — ${job.name}` : 'Create Job'}</h2>
          <button className="icon-btn" type="button" aria-label="Close modal" onClick={onClose} disabled={saving}>
            <IconClose />
          </button>
        </div>

        <form onSubmit={handleSubmit} noValidate>
          <div className="modal-body">
            {error ? <div className="form-error">{error}</div> : null}

            <div className="form-grid">
              <label className="field">
                <span>
                  Name <em>*</em>
                </span>
                <input
                  type="text"
                  required
                  autoFocus
                  placeholder="nightly-backup"
                  value={name}
                  onChange={(ev) => setName(ev.target.value)}
                />
              </label>
              <label className="field">
                <span>Namespace</span>
                <input type="text" value={namespace} readOnly />
              </label>
            </div>

            <label className="field">
              <span>Description</span>
              <input
                type="text"
                placeholder="Optional description"
                value={description}
                onChange={(ev) => setDescription(ev.target.value)}
              />
            </label>

            <div className="form-section-title">Schedule &amp; Concurrency</div>
            <div className="form-grid form-grid-3">
              <label className="field">
                <span>Schedule Kind</span>
                <select
                  value={scheduleKind}
                  onChange={(ev) => setScheduleKind(ev.target.value as ScheduleKind)}
                >
                  <option value="cron">Cron</option>
                  <option value="once">Once (one-shot)</option>
                  <option value="none">Manual only (none)</option>
                </select>
              </label>
              <label className="field">
                <span>Timezone</span>
                <input
                  type="text"
                  list="tz-options"
                  value={timezone}
                  placeholder="UTC"
                  onChange={(ev) => setTimezone(ev.target.value)}
                />
                <datalist id="tz-options">
                  <option value="UTC" />
                  <option value="Asia/Shanghai" />
                  <option value="Asia/Tokyo" />
                  <option value="Europe/London" />
                  <option value="Europe/Berlin" />
                  <option value="America/New_York" />
                  <option value="America/Los_Angeles" />
                </datalist>
              </label>
              <label className="field">
                <span>Concurrency Policy</span>
                <select
                  value={concurrency}
                  onChange={(ev) => setConcurrency(ev.target.value as ConcurrencyPolicy)}
                >
                  <option value="allow">allow</option>
                  <option value="forbid">forbid</option>
                  <option value="replace">replace</option>
                  <option value="queue">queue</option>
                </select>
              </label>
            </div>

            {scheduleKind !== 'none' ? (
              <div className={misfirePolicy === 'fire_all' ? 'form-grid form-grid-3' : 'form-grid'}>
                <label className="field">
                  <span>Misfire Policy</span>
                  <select
                    value={misfirePolicy}
                    onChange={(ev) => setMisfirePolicy(ev.target.value as MisfirePolicy)}
                  >
                    <option value="fire_once">fire_once</option>
                    <option value="ignore">ignore</option>
                    <option value="fire_all">fire_all</option>
                  </select>
                </label>
                <label className="field">
                  <span>Misfire Grace (ms)</span>
                  <input
                    type="number"
                    min={0}
                    step={1000}
                    value={misfireGraceMs}
                    onChange={(ev) => setMisfireGraceMs(ev.target.value)}
                  />
                </label>
                {misfirePolicy === 'fire_all' ? (
                  <label className="field">
                    <span>Max Catchup</span>
                    <input
                      type="number"
                      min={1}
                      max={1000}
                      value={maxMisfireCatchup}
                      onChange={(ev) => setMaxMisfireCatchup(ev.target.value)}
                    />
                  </label>
                ) : null}
              </div>
            ) : null}

            {scheduleKind === 'cron' ? (
              <label className="field">
                <span>
                  Cron Expression <em>*</em>
                </span>
                <input
                  type="text"
                  className="mono"
                  placeholder="0 * * * *"
                  value={cronExpr}
                  onChange={(ev) => setCronExpr(ev.target.value)}
                />
                <div className="preset-row">
                  {CRON_PRESETS.map((p) => (
                    <button
                      key={p.value}
                      type="button"
                      className="preset-chip"
                      onClick={() => setCronExpr(p.value)}
                    >
                      {p.label}
                    </button>
                  ))}
                </div>
              </label>
            ) : null}

            {scheduleKind === 'once' ? (
              <label className="field">
                <span>
                  Run At (local time) <em>*</em>
                </span>
                <input
                  type="datetime-local"
                  value={runAt}
                  onChange={(ev) => setRunAt(ev.target.value)}
                />
              </label>
            ) : null}

            <div className="form-section-title">
              <span>Executor</span>
              <label className="inline-check">
                <input
                  type="checkbox"
                  checked={rawMode}
                  onChange={(ev) => handleToggleRawMode(ev.target.checked)}
                />
                <span>Raw JSON</span>
              </label>
            </div>

            <div className="form-grid form-grid-3">
              <label className="field">
                <span>Executor Type</span>
                <select
                  value={executorType}
                  onChange={(ev) => setExecutorType(ev.target.value as ExecutorType)}
                >
                  <option value="shell">shell</option>
                  <option value="http">http</option>
                </select>
              </label>
              <label className="field">
                <span>Dispatch Mode</span>
                <select
                  value={dispatchMode}
                  onChange={(ev) => setDispatchMode(ev.target.value as DispatchMode)}
                >
                  <option value="normal">normal</option>
                  <option value="shard">shard</option>
                  <option value="broadcast">broadcast</option>
                </select>
              </label>
              {dispatchMode === 'shard' ? (
                <label className="field">
                  <span>Shard Count</span>
                  <input
                    type="number"
                    min={1}
                    max={1024}
                    value={shardTotal}
                    onChange={(ev) => setShardTotal(ev.target.value)}
                  />
                </label>
              ) : (
                <label className="field">
                  <span>Target Group</span>
                  <input
                    type="text"
                    value={targetGroup}
                    placeholder="default"
                    onChange={(ev) => setTargetGroup(ev.target.value)}
                  />
                </label>
              )}
            </div>

            <div className={dispatchMode === 'shard' ? 'form-grid' : undefined}>
              {dispatchMode === 'shard' ? (
                <label className="field">
                  <span>Target Group</span>
                  <input
                    type="text"
                    value={targetGroup}
                    placeholder="default"
                    onChange={(ev) => setTargetGroup(ev.target.value)}
                  />
                </label>
              ) : null}
              <label className="field">
                <span>Target Tags</span>
                <input
                  type="text"
                  value={targetTags}
                  placeholder="linux, zone-a"
                  onChange={(ev) => setTargetTags(ev.target.value)}
                />
              </label>
            </div>

            <label className="field">
              <span>Secret Refs (comma-separated names)</span>
              <input
                type="text"
                className="mono"
                value={secretRefs}
                placeholder="DB_PASSWORD, API_TOKEN"
                onChange={(ev) => setSecretRefs(ev.target.value)}
              />
            </label>

            {rawMode ? (
              <label className="field">
                <span>executor_config JSON</span>
                <textarea
                  className="mono"
                  rows={6}
                  spellCheck={false}
                  value={rawConfig}
                  onChange={(ev) => setRawConfig(ev.target.value)}
                />
              </label>
            ) : executorType === 'shell' ? (
              <>
                <div className="form-grid">
                  <label className="field">
                    <span>
                      Command <em>*</em>
                    </span>
                    <input
                      type="text"
                      className="mono"
                      placeholder="/bin/sh"
                      value={shellCommand}
                      onChange={(ev) => setShellCommand(ev.target.value)}
                    />
                  </label>
                  <label className="field">
                    <span>Working Directory</span>
                    <input
                      type="text"
                      className="mono"
                      placeholder="/var/lib/schedar"
                      value={shellWorkingDir}
                      onChange={(ev) => setShellWorkingDir(ev.target.value)}
                    />
                  </label>
                </div>
                <label className="field">
                  <span>Arguments (one per line)</span>
                  <textarea
                    className="mono"
                    rows={2}
                    placeholder={'-c\necho hello from schedar'}
                    value={shellArgs}
                    onChange={(ev) => setShellArgs(ev.target.value)}
                  />
                </label>
                <label className="field">
                  <span>Environment JSON (optional)</span>
                  <textarea
                    className="mono"
                    rows={2}
                    placeholder='{"ENV": "prod"}'
                    value={shellEnv}
                    onChange={(ev) => setShellEnv(ev.target.value)}
                  />
                </label>
              </>
            ) : (
              <>
                <div className="form-grid form-grid-http">
                  <label className="field">
                    <span>Method</span>
                    <select value={httpMethod} onChange={(ev) => setHttpMethod(ev.target.value)}>
                      <option value="GET">GET</option>
                      <option value="POST">POST</option>
                      <option value="PUT">PUT</option>
                      <option value="PATCH">PATCH</option>
                      <option value="DELETE">DELETE</option>
                    </select>
                  </label>
                  <label className="field">
                    <span>
                      URL <em>*</em>
                    </span>
                    <input
                      type="url"
                      className="mono"
                      placeholder="https://api.example.com/hook"
                      value={httpUrl}
                      onChange={(ev) => setHttpUrl(ev.target.value)}
                    />
                  </label>
                </div>
                <div className="form-grid">
                  <label className="field">
                    <span>Headers JSON (optional)</span>
                    <textarea
                      className="mono"
                      rows={2}
                      placeholder='{"Content-Type": "application/json"}'
                      value={httpHeaders}
                      onChange={(ev) => setHttpHeaders(ev.target.value)}
                    />
                  </label>
                  <label className="field">
                    <span>Request Body (optional)</span>
                    <textarea
                      className="mono"
                      rows={2}
                      placeholder='{"event": "ping"}'
                      value={httpBody}
                      onChange={(ev) => setHttpBody(ev.target.value)}
                    />
                  </label>
                </div>
              </>
            )}

            <div className="form-section-title">Execution Limits &amp; Retries</div>
            <div className="form-grid form-grid-3">
              <label className="field">
                <span>Timeout (ms)</span>
                <input
                  type="number"
                  min={1000}
                  step={1000}
                  value={timeoutMs}
                  onChange={(ev) => setTimeoutMs(ev.target.value)}
                />
              </label>
              <label className="field">
                <span>Max Attempts</span>
                <input
                  type="number"
                  min={1}
                  max={100}
                  value={maxAttempts}
                  onChange={(ev) => setMaxAttempts(ev.target.value)}
                />
              </label>
              <label className="field">
                <span>Retry Backoff (ms)</span>
                <input
                  type="number"
                  min={0}
                  step={1000}
                  value={retryBackoffMs}
                  onChange={(ev) => setRetryBackoffMs(ev.target.value)}
                />
              </label>
            </div>

            <label className="inline-check mt-sm">
              <input
                type="checkbox"
                checked={enabled}
                onChange={(ev) => setEnabled(ev.target.checked)}
              />
              <span>Enabled immediately after saving</span>
            </label>
          </div>

          <div className="modal-footer">
            <button type="button" className="btn btn-ghost" onClick={onClose} disabled={saving}>
              Cancel
            </button>
            <button type="submit" className="btn btn-primary" disabled={saving}>
              {job ? 'Update Job' : 'Create Job'}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}
