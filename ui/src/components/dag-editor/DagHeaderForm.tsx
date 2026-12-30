import type { ConcurrencyPolicy, ScheduleKind } from '../../types/api';
import { IconClose, IconLayout } from '../Icons';

interface DagHeaderFormProps {
  isEditing: boolean;
  name: string;
  description: string;
  enabled: boolean;
  scheduleKind: ScheduleKind;
  cronExpr: string;
  timezone: string;
  runAt: string;
  concurrencyPolicy: ConcurrencyPolicy;
  editorMode: 'canvas' | 'json';
  saving: boolean;
  onNameChange: (value: string) => void;
  onDescriptionChange: (value: string) => void;
  onEnabledChange: (value: boolean) => void;
  onScheduleKindChange: (value: ScheduleKind) => void;
  onCronExprChange: (value: string) => void;
  onTimezoneChange: (value: string) => void;
  onRunAtChange: (value: string) => void;
  onConcurrencyPolicyChange: (value: ConcurrencyPolicy) => void;
  onSwitchMode: (mode: 'canvas' | 'json') => void;
  onAutoLayout: () => void;
  onSave: () => void;
  onClose: () => void;
}

export function DagHeaderForm({
  isEditing,
  name,
  description,
  enabled,
  scheduleKind,
  cronExpr,
  timezone,
  runAt,
  concurrencyPolicy,
  editorMode,
  saving,
  onNameChange,
  onDescriptionChange,
  onEnabledChange,
  onScheduleKindChange,
  onCronExprChange,
  onTimezoneChange,
  onRunAtChange,
  onConcurrencyPolicyChange,
  onSwitchMode,
  onAutoLayout,
  onSave,
  onClose,
}: DagHeaderFormProps) {
  return (
    <div className="dag-topbar">
      <div className="dag-meta-row">
        <input
          className="dag-name-input"
          placeholder="Workflow name"
          value={name}
          disabled={isEditing}
          onChange={(ev) => onNameChange(ev.target.value)}
        />
        <input
          className="dag-desc-input"
          placeholder="Description (optional)"
          value={description}
          onChange={(ev) => onDescriptionChange(ev.target.value)}
        />
        <select
          className="select-compact"
          value={scheduleKind}
          aria-label="Schedule kind"
          onChange={(ev) => onScheduleKindChange(ev.target.value as ScheduleKind)}
        >
          <option value="none">Manual</option>
          <option value="cron">Cron</option>
          <option value="once">Once</option>
        </select>
        {scheduleKind === 'cron' ? (
          <input
            className="mono dag-cron-input"
            placeholder="0 * * * *"
            value={cronExpr}
            onChange={(ev) => onCronExprChange(ev.target.value)}
          />
        ) : null}
        {scheduleKind === 'once' ? (
          <input
            type="datetime-local"
            className="mono dag-cron-input"
            value={runAt}
            onChange={(ev) => onRunAtChange(ev.target.value)}
          />
        ) : null}
        {scheduleKind !== 'none' ? (
          <input
            className="mono dag-tz-input"
            placeholder="UTC"
            value={timezone}
            onChange={(ev) => onTimezoneChange(ev.target.value)}
            title="Timezone"
          />
        ) : null}
        <select
          className="select-compact"
          value={concurrencyPolicy}
          aria-label="Concurrency policy"
          onChange={(ev) => onConcurrencyPolicyChange(ev.target.value as ConcurrencyPolicy)}
        >
          <option value="allow">Allow overlap</option>
          <option value="forbid">Forbid overlap</option>
          <option value="replace">Replace active</option>
          <option value="queue">Queue runs</option>
        </select>
        <label className="dag-enabled-toggle">
          <input
            type="checkbox"
            checked={enabled}
            onChange={(ev) => onEnabledChange(ev.target.checked)}
          />
          <span>Enabled</span>
        </label>
      </div>

      <div className="dag-actions-row">
        <div className="segmented">
          <button
            type="button"
            className={editorMode === 'canvas' ? 'active' : ''}
            onClick={() => onSwitchMode('canvas')}
          >
            Canvas
          </button>
          <button
            type="button"
            className={editorMode === 'json' ? 'active' : ''}
            onClick={() => onSwitchMode('json')}
          >
            JSON
          </button>
        </div>
        {editorMode === 'canvas' ? (
          <button type="button" className="btn btn-sm" onClick={onAutoLayout}>
            <IconLayout size={13} />
            Auto Layout
          </button>
        ) : null}
        <button
          type="button"
          className="btn btn-primary btn-sm"
          disabled={saving}
          onClick={onSave}
        >
          {saving ? 'Saving…' : isEditing ? 'Save Version' : 'Create Workflow'}
        </button>
        <button type="button" className="icon-btn" aria-label="Close" onClick={onClose}>
          <IconClose size={15} />
        </button>
      </div>
    </div>
  );
}
