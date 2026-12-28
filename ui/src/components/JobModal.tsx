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

  // gRPC fields
  const [grpcEndpoint, setGrpcEndpoint] = useState('');
  const [grpcService, setGrpcService] = useState('');
  const [grpcMethod, setGrpcMethod] = useState('');
  const [grpcCodec, setGrpcCodec] = useState('json');
  const [grpcPayload, setGrpcPayload] = useState('{}');

  // Docker fields
  const [dockerImage, setDockerImage] = useState('');
  const [dockerCommand, setDockerCommand] = useState('');
  const [dockerNetwork, setDockerNetwork] = useState('');

  // Kubernetes Job fields
  const [k8sNamespace, setK8sNamespace] = useState('default');
  const [k8sImage, setK8sImage] = useState('');
  const [k8sCommand, setK8sCommand] = useState('');
  const [k8sApiServer, setK8sApiServer] = useState('');

  // SDK fields
  const [sdkHandler, setSdkHandler] = useState('');

  // MapReduce guide fields
  const [mrMaxSubtasks, setMrMaxSubtasks] = useState('');
  const [mrEnableReduce, setMrEnableReduce] = useState(false);
  const [mrReduceType, setMrReduceType] = useState<'shell' | 'http'>('shell');
  const [mrReduceCommand, setMrReduceCommand] = useState('/bin/sh');
  const [mrReduceArgs, setMrReduceArgs] = useState('-c\ncat');
  const [mrReduceUrl, setMrReduceUrl] = useState('');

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
    } else if (type === 'grpc') {
      setGrpcEndpoint(typeof cfg.endpoint === 'string' ? cfg.endpoint : '');
      setGrpcService(typeof cfg.service === 'string' ? cfg.service : '');
      setGrpcMethod(typeof cfg.method === 'string' ? cfg.method : '');
      setGrpcCodec(typeof cfg.codec === 'string' ? cfg.codec : 'json');
      setGrpcPayload(cfg.payload !== undefined ? JSON.stringify(cfg.payload, null, 2) : '{}');
    } else if (type === 'docker') {
      setDockerImage(typeof cfg.image === 'string' ? cfg.image : '');
      setDockerCommand(Array.isArray(cfg.command) ? cfg.command.map(String).join('\n') : '');
      setDockerNetwork(typeof cfg.network === 'string' ? cfg.network : '');
    } else if (type === 'k8s_job') {
      setK8sNamespace(typeof cfg.namespace === 'string' ? cfg.namespace : 'default');
      setK8sImage(typeof cfg.image === 'string' ? cfg.image : '');
      setK8sCommand(Array.isArray(cfg.command) ? cfg.command.map(String).join('\n') : '');
      setK8sApiServer(typeof cfg.api_server === 'string' ? cfg.api_server : '');
    } else if (type === 'sdk') {
      setSdkHandler(typeof cfg.handler === 'string' ? cfg.handler : '');
    } else {
      setShellCommand(typeof cfg.command === 'string' ? cfg.command : '');
      setShellArgs(Array.isArray(cfg.args) ? cfg.args.map(String).join('\n') : '');
      setShellWorkingDir(typeof cfg.working_dir === 'string' ? cfg.working_dir : '');
      setShellEnv(cfg.env ? JSON.stringify(cfg.env, null, 2) : '');
    }

    setMrMaxSubtasks(
      typeof cfg.max_subtasks === 'number' && Number.isFinite(cfg.max_subtasks)
        ? String(cfg.max_subtasks)
        : ''
    );
    const rc = cfg.reduce_config;
    if (rc && typeof rc === 'object' && !Array.isArray(rc)) {
      const rObj = rc as Record<string, unknown>;
      setMrEnableReduce(true);
      const rType = rObj.executor_type === 'http' ? 'http' : 'shell';
      setMrReduceType(rType);
      const rExec =
        rObj.executor_config && typeof rObj.executor_config === 'object'
          ? (rObj.executor_config as Record<string, unknown>)
          : rObj;
      setMrReduceCommand(typeof rExec.command === 'string' ? rExec.command : '/bin/sh');
      setMrReduceArgs(Array.isArray(rExec.args) ? rExec.args.map(String).join('\n') : '');
      setMrReduceUrl(typeof rExec.url === 'string' ? rExec.url : '');
    } else {
      setMrEnableReduce(false);
      setMrReduceType('shell');
      setMrReduceCommand('/bin/sh');
      setMrReduceArgs('-c\ncat');
      setMrReduceUrl('');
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
    const execType: ExecutorType =
      job?.executor_type === 'http' ||
      job?.executor_type === 'grpc' ||
      job?.executor_type === 'docker' ||
      job?.executor_type === 'k8s_job' ||
      job?.executor_type === 'sdk'
        ? job.executor_type
        : 'shell';
    setExecutorType(execType);
    const mode: DispatchMode =
      job?.dispatch_mode === 'broadcast' ||
      job?.dispatch_mode === 'shard' ||
      job?.dispatch_mode === 'map_reduce'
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
    setShellCommand('');
    setShellArgs('');
    setShellWorkingDir('');
    setShellEnv('');
    setHttpMethod('POST');
    setHttpUrl('');
    setHttpHeaders('');
    setHttpBody('');
    setGrpcEndpoint('');
    setGrpcService('');
    setGrpcMethod('');
    setGrpcCodec('json');
    setGrpcPayload('{}');
    setDockerImage('');
    setDockerCommand('');
    setDockerNetwork('');
    setK8sNamespace('default');
    setK8sImage('');
    setK8sCommand('');
    setK8sApiServer('');
    setSdkHandler('');
    populateExecutorFields(execType, cfg);
  }, [open, job]);

  if (!open) return null;

  const buildStructuredConfig = (): Record<string, unknown> => {
    const attachMapReduce = (cfg: Record<string, unknown>): Record<string, unknown> => {
      if (dispatchMode !== 'map_reduce') return cfg;
      const out = { ...cfg };
      const parsedMax = Number.parseInt(mrMaxSubtasks, 10);
      if (Number.isFinite(parsedMax) && parsedMax > 0) {
        out.max_subtasks = parsedMax;
      }
      if (mrEnableReduce) {
        if (mrReduceType === 'http') {
          if (!mrReduceUrl.trim()) throw new Error('Reduce HTTP URL is required.');
          out.reduce_config = {
            executor_type: 'http',
            executor_config: { method: 'POST', url: mrReduceUrl.trim() },
          };
        } else {
          if (!mrReduceCommand.trim()) throw new Error('Reduce shell command is required.');
          const args = mrReduceArgs
            .split('\n')
            .map((line) => line.replace(/\r$/, ''))
            .filter((line) => line.length > 0);
          out.reduce_config = {
            executor_type: 'shell',
            executor_config: { command: mrReduceCommand.trim(), args },
          };
        }
      }
      return out;
    };

    if (executorType === 'sdk') {
      const handler = sdkHandler.trim();
      if (!handler) throw new Error('SDK handler name is required.');
      return attachMapReduce({ handler });
    }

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
      return attachMapReduce(cfg);
    }

    if (executorType === 'grpc') {
      const endpoint = grpcEndpoint.trim();
      const method = grpcMethod.trim();
      if (!endpoint || !method) throw new Error('gRPC endpoint and method are required.');
      const cfg: Record<string, unknown> = {
        endpoint,
        service: grpcService.trim(),
        method,
        codec: grpcCodec,
      };
      const payloadRaw = grpcPayload.trim();
      if (payloadRaw) {
        cfg.payload = grpcCodec === 'raw_base64' ? payloadRaw : parseJsonObject(payloadRaw, 'gRPC payload');
      }
      return attachMapReduce(cfg);
    }

    if (executorType === 'docker') {
      const image = dockerImage.trim();
      if (!image) throw new Error('Docker image is required.');
      const cfg: Record<string, unknown> = { image };
      const command = dockerCommand
        .split('\n')
        .map((line) => line.replace(/\r$/, ''))
        .filter((line) => line.length > 0);
      if (command.length > 0) cfg.command = command;
      if (dockerNetwork.trim()) cfg.network = dockerNetwork.trim();
      return attachMapReduce(cfg);
    }

    if (executorType === 'k8s_job') {
      const image = k8sImage.trim();
      if (!image) throw new Error('Kubernetes Job image is required.');
      const cfg: Record<string, unknown> = {
        namespace: k8sNamespace.trim() || 'default',
        image,
      };
      const command = k8sCommand
        .split('\n')
        .map((line) => line.replace(/\r$/, ''))
        .filter((line) => line.length > 0);
      if (command.length > 0) cfg.command = command;
      if (k8sApiServer.trim()) cfg.api_server = k8sApiServer.trim();
      return attachMapReduce(cfg);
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
    return attachMapReduce(cfg);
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
                  <option value="grpc">grpc</option>
                  <option value="docker">docker</option>
                  <option value="k8s_job">k8s_job</option>
                  <option value="sdk">sdk</option>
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
                  <option value="map_reduce">map_reduce</option>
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
              ) : executorType === 'sdk' ? (
              <label className="field">
                <span>
                  SDK Handler Name <em>*</em>
                </span>
                <input
                  type="text"
                  className="mono"
                  placeholder="process_order"
                  value={sdkHandler}
                  onChange={(ev) => setSdkHandler(ev.target.value)}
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
            ) : executorType === 'grpc' ? (
              <>
                <div className="form-grid">
                  <label className="field">
                    <span>
                      Endpoint <em>*</em>
                    </span>
                    <input
                      type="text"
                      className="mono"
                      placeholder="http://127.0.0.1:50051"
                      value={grpcEndpoint}
                      onChange={(ev) => setGrpcEndpoint(ev.target.value)}
                    />
                  </label>
                  <label className="field">
                    <span>Codec</span>
                    <select value={grpcCodec} onChange={(ev) => setGrpcCodec(ev.target.value)}>
                      <option value="json">json</option>
                      <option value="health">health</option>
                      <option value="raw_base64">raw_base64</option>
                    </select>
                  </label>
                </div>
                <div className="form-grid">
                  <label className="field">
                    <span>Service</span>
                    <input
                      type="text"
                      className="mono"
                      placeholder="grpc.health.v1.Health"
                      value={grpcService}
                      onChange={(ev) => setGrpcService(ev.target.value)}
                    />
                  </label>
                  <label className="field">
                    <span>
                      Method <em>*</em>
                    </span>
                    <input
                      type="text"
                      className="mono"
                      placeholder="Check"
                      value={grpcMethod}
                      onChange={(ev) => setGrpcMethod(ev.target.value)}
                    />
                  </label>
                </div>
                <label className="field">
                  <span>Payload</span>
                  <textarea
                    className="mono"
                    rows={2}
                    placeholder='{"service": ""}'
                    value={grpcPayload}
                    onChange={(ev) => setGrpcPayload(ev.target.value)}
                  />
                </label>
              </>
            ) : executorType === 'docker' ? (
              <>
                <div className="form-grid">
                  <label className="field">
                    <span>
                      Image <em>*</em>
                    </span>
                    <input
                      type="text"
                      className="mono"
                      placeholder="alpine:3.20"
                      value={dockerImage}
                      onChange={(ev) => setDockerImage(ev.target.value)}
                    />
                  </label>
                  <label className="field">
                    <span>Network (optional)</span>
                    <input
                      type="text"
                      className="mono"
                      placeholder="bridge"
                      value={dockerNetwork}
                      onChange={(ev) => setDockerNetwork(ev.target.value)}
                    />
                  </label>
                </div>
                <label className="field">
                  <span>Command &amp; Args (one per line)</span>
                  <textarea
                    className="mono"
                    rows={2}
                    placeholder={'sh\n-c\necho hello'}
                    value={dockerCommand}
                    onChange={(ev) => setDockerCommand(ev.target.value)}
                  />
                </label>
              </>
            ) : executorType === 'k8s_job' ? (
              <>
                <div className="form-grid">
                  <label className="field">
                    <span>
                      Image <em>*</em>
                    </span>
                    <input
                      type="text"
                      className="mono"
                      placeholder="busybox:1.36"
                      value={k8sImage}
                      onChange={(ev) => setK8sImage(ev.target.value)}
                    />
                  </label>
                  <label className="field">
                    <span>K8s Namespace</span>
                    <input
                      type="text"
                      className="mono"
                      placeholder="default"
                      value={k8sNamespace}
                      onChange={(ev) => setK8sNamespace(ev.target.value)}
                    />
                  </label>
                </div>
                <label className="field">
                  <span>Command (one per line)</span>
                  <textarea
                    className="mono"
                    rows={2}
                    placeholder={'echo\nhello'}
                    value={k8sCommand}
                    onChange={(ev) => setK8sCommand(ev.target.value)}
                  />
                </label>
                <label className="field">
                  <span>API Server (optional, defaults to in-cluster)</span>
                  <input
                    type="text"
                    className="mono"
                    placeholder="https://kubernetes.default.svc"
                    value={k8sApiServer}
                    onChange={(ev) => setK8sApiServer(ev.target.value)}
                  />
                </label>
              </>
            ) : executorType === 'sdk' ? (
              <label className="field">
                <span>
                  SDK Handler Name <em>*</em>
                </span>
                <input
                  type="text"
                  className="mono"
                  placeholder="process_order"
                  value={sdkHandler}
                  onChange={(ev) => setSdkHandler(ev.target.value)}
                />
              </label>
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

            {!rawMode && dispatchMode === 'map_reduce' ? (
              <div className="mr-wizard-wrap">
                <div className="mr-wizard-grid">
                  <div className="mr-step-card">
                    <div className="mr-step-title">1. Split (map_root)</div>
                    <p className="mr-step-desc">
                      The executor above runs first and outputs a JSON object containing a{' '}
                      <code className="mono">map_items</code> array (one payload per subtask).
                    </p>
                  </div>
                  <div className="mr-step-card">
                    <div className="mr-step-title">2. Map (map_subtask)</div>
                    <p className="mr-step-desc">
                      Workers fan out one subtask per item in parallel.
                    </p>
                    <label className="field" style={{ marginTop: 6 }}>
                      <span>Max Subtasks (optional)</span>
                      <input
                        type="number"
                        min={1}
                        max={10000}
                        placeholder="Default"
                        value={mrMaxSubtasks}
                        onChange={(ev) => setMrMaxSubtasks(ev.target.value)}
                      />
                    </label>
                  </div>
                  <div className="mr-step-card">
                    <div className="mr-step-title">3. Reduce (reduce_config)</div>
                    <label className="inline-check" style={{ marginBottom: 6 }}>
                      <input
                        type="checkbox"
                        checked={mrEnableReduce}
                        onChange={(ev) => setMrEnableReduce(ev.target.checked)}
                      />
                      <span>Enable Reduce step</span>
                    </label>
                    {mrEnableReduce ? (
                      <>
                        <label className="field">
                          <span>Reduce Executor</span>
                          <select
                            value={mrReduceType}
                            onChange={(ev) => setMrReduceType(ev.target.value as 'shell' | 'http')}
                          >
                            <option value="shell">shell</option>
                            <option value="http">http</option>
                          </select>
                        </label>
                        {mrReduceType === 'http' ? (
                          <label className="field">
                            <span>URL</span>
                            <input
                              type="url"
                              className="mono"
                              placeholder="https://api.example.com/reduce"
                              value={mrReduceUrl}
                              onChange={(ev) => setMrReduceUrl(ev.target.value)}
                            />
                          </label>
                        ) : (
                          <>
                            <label className="field">
                              <span>Command</span>
                              <input
                                type="text"
                                className="mono"
                                value={mrReduceCommand}
                                onChange={(ev) => setMrReduceCommand(ev.target.value)}
                              />
                            </label>
                            <label className="field">
                              <span>Args (one per line)</span>
                              <textarea
                                className="mono"
                                rows={2}
                                value={mrReduceArgs}
                                onChange={(ev) => setMrReduceArgs(ev.target.value)}
                              />
                            </label>
                          </>
                        )}
                      </>
                    ) : (
                      <p className="mr-step-desc">
                        Optional aggregation step after all map subtasks succeed.
                      </p>
                    )}
                  </div>
                </div>
                <div className="hint-text" style={{ marginTop: 6 }}>
                  Need multi-stage branching or visual DAG editing? Create a Workflow with a{' '}
                  <code className="mono">dynamic_map</code> node.
                </div>
              </div>
            ) : null}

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
