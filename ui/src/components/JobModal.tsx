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
import { ExecutionPolicySection } from './job-modal/ExecutionPolicySection';
import { ExecutorConfigSection } from './job-modal/ExecutorConfigSection';
import {
  buildExecutorConfig,
  defaultExecutorFormState,
  extractExecutorFields,
  type ExecutorFormState,
  parseJsonObject,
} from './job-modal/helpers';
import { ScheduleSection } from './job-modal/ScheduleSection';

interface JobModalProps {
  open: boolean;
  namespace: string;
  job: Job | null;
  onSave: (payload: JobPayload, editingId: string | null) => Promise<void>;
  onClose: () => void;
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
  const [execState, setExecState] = useState<ExecutorFormState>(defaultExecutorFormState);

  const [timeoutMs, setTimeoutMs] = useState('300000');
  const [maxAttempts, setMaxAttempts] = useState('1');
  const [retryBackoffMs, setRetryBackoffMs] = useState('10000');
  const [enabled, setEnabled] = useState(true);

  const [error, setError] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);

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
    setExecState(extractExecutorFields(execType, cfg));
  }, [open, job]);

  if (!open) return null;

  const handleToggleRawMode = (checked: boolean) => {
    if (checked) {
      try {
        setRawConfig(JSON.stringify(buildExecutorConfig(executorType, dispatchMode, execState), null, 2));
      } catch {
        // Keep current rawConfig text if structured fields are incomplete.
      }
    } else {
      try {
        const parsed = parseJsonObject(rawConfig, 'executor_config');
        setExecState(extractExecutorFields(executorType, parsed));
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
        : buildExecutorConfig(executorType, dispatchMode, execState);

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
          <button
            className="icon-btn"
            type="button"
            aria-label="Close modal"
            onClick={onClose}
            disabled={saving}
          >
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

            <ScheduleSection
              scheduleKind={scheduleKind}
              cronExpr={cronExpr}
              timezone={timezone}
              runAt={runAt}
              misfirePolicy={misfirePolicy}
              misfireGraceMs={misfireGraceMs}
              maxMisfireCatchup={maxMisfireCatchup}
              concurrency={concurrency}
              onScheduleKindChange={setScheduleKind}
              onCronExprChange={setCronExpr}
              onTimezoneChange={setTimezone}
              onRunAtChange={setRunAt}
              onMisfirePolicyChange={setMisfirePolicy}
              onMisfireGraceMsChange={setMisfireGraceMs}
              onMaxMisfireCatchupChange={setMaxMisfireCatchup}
              onConcurrencyChange={setConcurrency}
            />

            <ExecutorConfigSection
              executorType={executorType}
              dispatchMode={dispatchMode}
              shardTotal={shardTotal}
              targetGroup={targetGroup}
              targetTags={targetTags}
              secretRefs={secretRefs}
              rawMode={rawMode}
              rawConfig={rawConfig}
              execState={execState}
              onExecutorTypeChange={setExecutorType}
              onDispatchModeChange={setDispatchMode}
              onShardTotalChange={setShardTotal}
              onTargetGroupChange={setTargetGroup}
              onTargetTagsChange={setTargetTags}
              onSecretRefsChange={setSecretRefs}
              onToggleRawMode={handleToggleRawMode}
              onRawConfigChange={setRawConfig}
              onExecStatePatch={(patch) => setExecState((prev) => ({ ...prev, ...patch }))}
            />

            <ExecutionPolicySection
              timeoutMs={timeoutMs}
              maxAttempts={maxAttempts}
              retryBackoffMs={retryBackoffMs}
              enabled={enabled}
              onTimeoutMsChange={setTimeoutMs}
              onMaxAttemptsChange={setMaxAttempts}
              onRetryBackoffMsChange={setRetryBackoffMs}
              onEnabledChange={setEnabled}
            />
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
