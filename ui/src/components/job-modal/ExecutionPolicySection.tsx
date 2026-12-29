interface ExecutionPolicySectionProps {
  timeoutMs: string;
  maxAttempts: string;
  retryBackoffMs: string;
  enabled: boolean;
  onTimeoutMsChange: (value: string) => void;
  onMaxAttemptsChange: (value: string) => void;
  onRetryBackoffMsChange: (value: string) => void;
  onEnabledChange: (checked: boolean) => void;
}

export function ExecutionPolicySection({
  timeoutMs,
  maxAttempts,
  retryBackoffMs,
  enabled,
  onTimeoutMsChange,
  onMaxAttemptsChange,
  onRetryBackoffMsChange,
  onEnabledChange,
}: ExecutionPolicySectionProps) {
  return (
    <>
      <div className="form-section-title">Execution Limits &amp; Retries</div>
      <div className="form-grid form-grid-3">
        <label className="field">
          <span>Timeout (ms)</span>
          <input
            type="number"
            min={1000}
            step={1000}
            value={timeoutMs}
            onChange={(ev) => onTimeoutMsChange(ev.target.value)}
          />
        </label>
        <label className="field">
          <span>Max Attempts</span>
          <input
            type="number"
            min={1}
            max={100}
            value={maxAttempts}
            onChange={(ev) => onMaxAttemptsChange(ev.target.value)}
          />
        </label>
        <label className="field">
          <span>Retry Backoff (ms)</span>
          <input
            type="number"
            min={0}
            step={1000}
            value={retryBackoffMs}
            onChange={(ev) => onRetryBackoffMsChange(ev.target.value)}
          />
        </label>
      </div>

      <label className="inline-check mt-sm">
        <input
          type="checkbox"
          checked={enabled}
          onChange={(ev) => onEnabledChange(ev.target.checked)}
        />
        <span>Enabled immediately after saving</span>
      </label>
    </>
  );
}
