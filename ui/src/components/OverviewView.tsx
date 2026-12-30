import type { Execution, Job, StatsResponse, Worker, Workflow } from '../types/api';
import {
  ACTIVE_EXEC_STATUSES,
  formatDateTime,
  formatDuration,
  formatIntervalSeconds,
  formatRelative,
  normStatus,
  shortId,
} from '../utils/format';
import { IconActivity, IconClock, IconPlay, IconServer } from './Icons';
import { StatusBadge } from './StatusBadge';

interface OverviewViewProps {
  namespace: string;
  stats: StatsResponse | null;
  jobs: Job[];
  jobsById: Map<string, Job>;
  workflowsById: Map<string, Workflow>;
  executions: Execution[];
  workers: Worker[];
  onViewAllExecutions: () => void;
  onInspectExecution: (execId: string) => void;
  onCancelExecution: (execId: string) => void;
}

export function OverviewView({
  namespace,
  stats,
  jobs,
  jobsById,
  workflowsById,
  executions,
  workers,
  onViewAllExecutions,
  onInspectExecution,
  onCancelExecution,
}: OverviewViewProps) {
  const jobsTotal = stats?.jobs_total ?? jobs.length;
  const jobsEnabled = stats?.jobs_enabled ?? jobs.filter((j) => j.enabled).length;
  const namespacesCount = stats?.namespaces ?? 1;
  const workersOnline =
    stats?.workers_online ?? workers.filter((w) => normStatus(w.status) === 'online').length;
  const usedSlots = workers.reduce(
    (sum, w) => sum + (normStatus(w.status) !== 'offline' ? Number(w.used_slots || 0) : 0),
    0
  );
  const maxSlots = workers.reduce(
    (sum, w) => sum + (normStatus(w.status) !== 'offline' ? Number(w.max_slots || 0) : 0),
    0
  );
  const runningExecs =
    stats?.executions_running ??
    executions.filter((e) => ACTIVE_EXEC_STATUSES.has(normStatus(e.status))).length;

  const ok24 = stats?.executions_last_24h?.succeeded ?? 0;
  const fail24 = stats?.executions_last_24h?.failed ?? 0;
  const cancel24 = stats?.executions_last_24h?.canceled ?? 0;
  const total24 = ok24 + fail24 + cancel24;
  const okPct = total24 > 0 ? (ok24 / total24) * 100 : 0;
  const failPct = total24 > 0 ? (fail24 / total24) * 100 : 0;
  const cancelPct = total24 > 0 ? (cancel24 / total24) * 100 : 0;

  const recent = executions.slice(0, 8);

  return (
    <section className="view active" aria-labelledby="page-title">
      <div className="kpi-grid">
        <article className="kpi-card">
          <div className="kpi-head">
            <span className="kpi-label">Jobs</span>
            <span className="kpi-icon kpi-blue">
              <IconClock />
            </span>
          </div>
          <div className="kpi-value">{jobsTotal}</div>
          <div className="kpi-sub">
            {jobsEnabled} enabled · {namespacesCount} ns
          </div>
        </article>

        <article className="kpi-card">
          <div className="kpi-head">
            <span className="kpi-label">Online Workers</span>
            <span className="kpi-icon kpi-teal">
              <IconServer />
            </span>
          </div>
          <div className="kpi-value">{workersOnline}</div>
          <div className="kpi-sub">
            {usedSlots} / {maxSlots} slots in use
          </div>
        </article>

        <article className="kpi-card">
          <div className="kpi-head">
            <span className="kpi-label">Running</span>
            <span className="kpi-icon kpi-amber">
              <IconPlay />
            </span>
          </div>
          <div className="kpi-value">{runningExecs}</div>
          <div className="kpi-sub">Active executions</div>
        </article>

        <article className="kpi-card">
          <div className="kpi-head">
            <span className="kpi-label">24h Outcomes</span>
            <span className="kpi-icon kpi-emerald">
              <IconActivity />
            </span>
          </div>
          <div className="kpi-value kpi-split">
            <span className="text-success">{ok24}</span>
            <span className="kpi-sep">/</span>
            <span className="text-danger">{fail24}</span>
          </div>
          <div className="kpi-sub">Succeeded / Failed · {cancel24} canceled</div>
          <div className="ratio-bar" aria-hidden="true">
            <span className="ratio-seg ratio-success" style={{ width: `${okPct}%` }} />
            <span className="ratio-seg ratio-danger" style={{ width: `${failPct}%` }} />
            <span className="ratio-seg ratio-muted" style={{ width: `${cancelPct}%` }} />
          </div>
        </article>
      </div>

      {stats?.retention ? (
        <div className="panel panel-bento policy-panel">
          <div className="policy-grid">
            <div className="policy-item">
              <div className="policy-head">
                <span className="policy-label">History Retention GC</span>
                <span
                  className={`policy-badge${stats.retention.gc_enabled ? ' active' : ''}`}
                >
                  {stats.retention.gc_enabled
                    ? `Active · ${stats.retention.retention_days}d`
                    : 'Disabled · Unlimited'}
                </span>
              </div>
              <div className="policy-sub">
                {stats.retention.gc_enabled
                  ? `Sweeps expired executions, alerts, and audit logs every ${formatIntervalSeconds(stats.retention.gc_interval_secs)}`
                  : 'Set --retention-days to enable automatic history pruning'}
              </div>
            </div>

            <div className="policy-item">
              <div className="policy-head">
                <span className="policy-label">Cold Log Archiving</span>
                <span
                  className={`policy-badge${stats.retention.log_archive_enabled ? ' active' : ''}`}
                >
                  {stats.retention.log_archive_enabled
                    ? `Active · ${(stats.retention.log_archive_backend || 'archive').toUpperCase()}`
                    : 'Disabled'}
                </span>
              </div>
              <div className="policy-sub">
                {stats.retention.log_archive_enabled
                  ? `Archives completed attempt logs after ${formatIntervalSeconds(stats.retention.log_archive_after_secs)}`
                  : 'Task logs remain in the primary database'}
              </div>
            </div>
          </div>
        </div>
      ) : null}

      <div className="panel panel-bento">
        <div className="panel-header">
          <div className="panel-title-wrap">
            <h2 className="panel-title">Recent Executions</h2>
            <span className="ns-pill">{namespace}</span>
          </div>
          <div className="panel-actions">
            <button className="btn btn-ghost btn-sm" type="button" onClick={onViewAllExecutions}>
              View all
            </button>
          </div>
        </div>

        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Execution</th>
                <th>Target</th>
                <th>Trigger</th>
                <th>Status</th>
                <th>Started</th>
                <th>Duration</th>
                <th className="col-actions">Actions</th>
              </tr>
            </thead>
            <tbody>
              {recent.length === 0 ? (
                <tr>
                  <td colSpan={7} className="empty-cell">
                    No executions yet.
                  </td>
                </tr>
              ) : (
                recent.map((exec) => {
                  const active = ACTIVE_EXEC_STATUSES.has(normStatus(exec.status));
                  const isWf = exec.target_kind === 'workflow';
                  const targetLabel = isWf
                    ? (workflowsById.get(exec.target_id)?.name ?? shortId(exec.target_id))
                    : (jobsById.get(exec.target_id)?.name ?? shortId(exec.target_id));
                  const startedRef = exec.started_at || exec.created_at;

                  return (
                    <tr
                      key={exec.id}
                      className="row-clickable"
                      onClick={() => onInspectExecution(exec.id)}
                    >
                      <td className="mono" title={exec.id}>
                        {shortId(exec.id)}
                      </td>
                      <td>
                        <div className="cell-primary">
                          {targetLabel}
                          {isWf ? (
                            <span className="chip pill-wf" style={{ marginLeft: 6 }}>
                              wf{exec.workflow_version ? ` v${exec.workflow_version}` : ''}
                            </span>
                          ) : null}
                        </div>
                      </td>
                      <td>
                        <span className="tag">{exec.trigger_kind || 'manual'}</span>
                      </td>
                      <td>
                        <StatusBadge status={exec.status} />
                      </td>
                      <td title={formatDateTime(startedRef)}>{formatRelative(startedRef)}</td>
                      <td className="mono">{formatDuration(exec.started_at, exec.finished_at)}</td>
                      <td className="col-actions" onClick={(ev) => ev.stopPropagation()}>
                        <div className="actions-cell">
                          {active && normStatus(exec.status) !== 'canceling' ? (
                            <button
                              type="button"
                              className="btn btn-danger btn-xs"
                              onClick={() => onCancelExecution(exec.id)}
                            >
                              Cancel
                            </button>
                          ) : null}
                          <button
                            type="button"
                            className="btn btn-ghost btn-xs"
                            onClick={() => onInspectExecution(exec.id)}
                          >
                            Logs
                          </button>
                        </div>
                      </td>
                    </tr>
                  );
                })
              )}
            </tbody>
          </table>
        </div>
      </div>
    </section>
  );
}
