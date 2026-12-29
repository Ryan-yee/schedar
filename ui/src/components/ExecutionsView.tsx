import { useEffect, useMemo, useState } from 'react';
import type {
  Execution,
  Job,
  RetentionPolicyInfo,
  TargetKind,
  ToastKind,
  Workflow,
} from '../types/api';
import {
  ACTIVE_EXEC_STATUSES,
  formatDateTime,
  formatDuration,
  formatRelative,
  normStatus,
  shortId,
} from '../utils/format';
import { BackfillsView } from './BackfillsView';
import { IconBackfill, IconSearch } from './Icons';
import { StatusBadge } from './StatusBadge';

interface ExecutionsViewProps {
  namespace: string;
  executions: Execution[];
  jobs: Job[];
  workflows: Workflow[];
  jobsById: Map<string, Job>;
  workflowsById: Map<string, Workflow>;
  retention?: RetentionPolicyInfo;
  backfillDraftTarget: { targetKind: TargetKind; targetId: string } | null;
  onClearBackfillDraft: () => void;
  onInspectExecution: (execId: string) => void;
  onCancelExecution: (execId: string) => void;
  toast: (message: string, kind?: ToastKind) => void;
}

export function ExecutionsView({
  namespace,
  executions,
  jobs,
  workflows,
  jobsById,
  workflowsById,
  retention,
  backfillDraftTarget,
  onClearBackfillDraft,
  onInspectExecution,
  onCancelExecution,
  toast,
}: ExecutionsViewProps) {
  const [subTab, setSubTab] = useState<'executions' | 'backfills'>('executions');
  const [search, setSearch] = useState('');
  const [statusFilter, setStatusFilter] = useState('all');
  const [triggerFilter, setTriggerFilter] = useState('all');

  useEffect(() => {
    if (backfillDraftTarget) {
      setSubTab('backfills');
    }
  }, [backfillDraftTarget]);

  const filtered = useMemo(() => {
    const q = search.trim().toLowerCase();
    return executions.filter((exec) => {
      if (statusFilter !== 'all' && normStatus(exec.status) !== statusFilter) return false;
      if (triggerFilter !== 'all' && normStatus(exec.trigger_kind) !== triggerFilter) return false;
      if (q) {
        const label =
          exec.target_kind === 'workflow'
            ? (workflowsById.get(exec.target_id)?.name ?? shortId(exec.target_id))
            : (jobsById.get(exec.target_id)?.name ?? shortId(exec.target_id));
        const hay = [exec.id, label, exec.error_message, exec.trigger_kind, exec.target_kind]
          .filter(Boolean)
          .join(' ')
          .toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });
  }, [executions, jobsById, workflowsById, search, statusFilter, triggerFilter]);

  return (
    <section className="view active view-stack" aria-labelledby="page-title">
      <div className="toolbar">
        <div className="segmented">
          <button
            type="button"
            className={subTab === 'executions' ? 'active' : ''}
            onClick={() => setSubTab('executions')}
          >
            Executions ({executions.length})
          </button>
          <button
            type="button"
            className={subTab === 'backfills' ? 'active' : ''}
            onClick={() => setSubTab('backfills')}
          >
            <IconBackfill size={13} />
            Backfills
          </button>
        </div>

        {subTab === 'executions' ? (
          <div className="toolbar-right">
            <div className="toolbar-filters">
              <div className="search-box">
                <IconSearch />
                <input
                  type="search"
                  placeholder="Search executions…"
                  autoComplete="off"
                  value={search}
                  onChange={(ev) => setSearch(ev.target.value)}
                />
              </div>
              <select
                className="select-sm"
                aria-label="Filter executions by status"
                value={statusFilter}
                onChange={(ev) => setStatusFilter(ev.target.value)}
              >
                <option value="all">All statuses</option>
                <option value="pending">Pending</option>
                <option value="running">Running</option>
                <option value="canceling">Canceling</option>
                <option value="succeeded">Succeeded</option>
                <option value="failed">Failed</option>
                <option value="canceled">Canceled</option>
                <option value="timed_out">Timed Out</option>
                <option value="skipped">Skipped</option>
              </select>
              <select
                className="select-sm"
                aria-label="Filter executions by trigger"
                value={triggerFilter}
                onChange={(ev) => setTriggerFilter(ev.target.value)}
              >
                <option value="all">All triggers</option>
                <option value="schedule">Schedule</option>
                <option value="manual">Manual</option>
                <option value="api">API</option>
                <option value="backfill">Backfill</option>
                <option value="rerun">Rerun</option>
              </select>
            </div>
            <div className="toolbar-meta">
              {filtered.length} execution{filtered.length === 1 ? '' : 's'}
              {retention ? (
                <span className="policy-inline-pill">
                  {retention.gc_enabled
                    ? `Retention: ${retention.retention_days}d`
                    : 'Retention: Unlimited'}
                </span>
              ) : null}
            </div>
          </div>
        ) : null}
      </div>

      {subTab === 'backfills' ? (
        <BackfillsView
          namespace={namespace}
          jobs={jobs}
          workflows={workflows}
          draftTarget={backfillDraftTarget}
          onClearDraft={onClearBackfillDraft}
          toast={toast}
        />
      ) : (
        <div className="panel panel-bento">
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Execution</th>
                <th>Target</th>
                <th>Trigger</th>
                <th>Status</th>
                <th>Scheduled</th>
                <th>Started</th>
                <th>Duration</th>
                <th className="col-actions">Actions</th>
              </tr>
            </thead>
            <tbody>
              {filtered.length === 0 ? (
                <tr>
                  <td colSpan={8} className="empty-cell">
                    {executions.length === 0
                      ? 'No executions recorded yet.'
                      : 'No executions match the current filters.'}
                  </td>
                </tr>
              ) : (
                filtered.map((exec) => {
                  const active = ACTIVE_EXEC_STATUSES.has(normStatus(exec.status));
                  const isWf = exec.target_kind === 'workflow';
                  const label = isWf
                    ? (workflowsById.get(exec.target_id)?.name ?? shortId(exec.target_id))
                    : (jobsById.get(exec.target_id)?.name ?? shortId(exec.target_id));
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
                          {label}
                          {isWf ? (
                            <span className="chip pill-wf" style={{ marginLeft: 6 }}>
                              wf{exec.workflow_version ? ` v${exec.workflow_version}` : ''}
                            </span>
                          ) : null}
                        </div>
                        {exec.error_message ? (
                          <div className="cell-sub text-danger" title={exec.error_message}>
                            {exec.error_message}
                          </div>
                        ) : null}
                      </td>
                      <td>
                        <span className="tag">{exec.trigger_kind || 'manual'}</span>
                      </td>
                      <td>
                        <StatusBadge status={exec.status} />
                      </td>
                      <td title={formatDateTime(exec.scheduled_time)}>
                        {exec.scheduled_time ? formatRelative(exec.scheduled_time) : '—'}
                      </td>
                      <td title={formatDateTime(exec.started_at || exec.created_at)}>
                        {formatDateTime(exec.started_at || exec.created_at)}
                      </td>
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
                            Inspect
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
      )}
    </section>
  );
}
