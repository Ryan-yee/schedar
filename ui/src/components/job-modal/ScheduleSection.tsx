import type { ConcurrencyPolicy, MisfirePolicy, ScheduleKind } from '../../types/api';
import { CRON_PRESETS } from './helpers';

interface ScheduleSectionProps {
  scheduleKind: ScheduleKind;
  cronExpr: string;
  timezone: string;
  runAt: string;
  misfirePolicy: MisfirePolicy;
  misfireGraceMs: string;
  maxMisfireCatchup: string;
  concurrency: ConcurrencyPolicy;
  onScheduleKindChange: (value: ScheduleKind) => void;
  onCronExprChange: (value: string) => void;
  onTimezoneChange: (value: string) => void;
  onRunAtChange: (value: string) => void;
  onMisfirePolicyChange: (value: MisfirePolicy) => void;
  onMisfireGraceMsChange: (value: string) => void;
  onMaxMisfireCatchupChange: (value: string) => void;
  onConcurrencyChange: (value: ConcurrencyPolicy) => void;
}

export function ScheduleSection({
  scheduleKind,
  cronExpr,
  timezone,
  runAt,
  misfirePolicy,
  misfireGraceMs,
  maxMisfireCatchup,
  concurrency,
  onScheduleKindChange,
  onCronExprChange,
  onTimezoneChange,
  onRunAtChange,
  onMisfirePolicyChange,
  onMisfireGraceMsChange,
  onMaxMisfireCatchupChange,
  onConcurrencyChange,
}: ScheduleSectionProps) {
  return (
    <>
      <div className="form-section-title">Schedule &amp; Concurrency</div>
      <div className="form-grid form-grid-3">
        <label className="field">
          <span>Schedule Kind</span>
          <select
            value={scheduleKind}
            onChange={(ev) => onScheduleKindChange(ev.target.value as ScheduleKind)}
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
            onChange={(ev) => onTimezoneChange(ev.target.value)}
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
            onChange={(ev) => onConcurrencyChange(ev.target.value as ConcurrencyPolicy)}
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
              onChange={(ev) => onMisfirePolicyChange(ev.target.value as MisfirePolicy)}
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
              onChange={(ev) => onMisfireGraceMsChange(ev.target.value)}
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
                onChange={(ev) => onMaxMisfireCatchupChange(ev.target.value)}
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
            onChange={(ev) => onCronExprChange(ev.target.value)}
          />
          <div className="preset-row">
            {CRON_PRESETS.map((p) => (
              <button
                key={p.value}
                type="button"
                className="preset-chip"
                onClick={() => onCronExprChange(p.value)}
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
          <input type="datetime-local" value={runAt} onChange={(ev) => onRunAtChange(ev.target.value)} />
        </label>
      ) : null}
    </>
  );
}
