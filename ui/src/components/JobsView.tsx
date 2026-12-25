import { useMemo, useState } from 'react';
import type { Job } from '../types/api';
import { formatDateTime, formatRelative, normStatus } from '../utils/format';
import { IconSearch, IconTrash } from './Icons';

interface JobsViewProps {
  jobs: Job[];
  onCreateJob: () => void;
  onEditJob: (job: Job) => void;
  onToggleJob: (job: Job, enabled: boolean) => void;
  onTriggerJob: (job: Job) => void;
  onDeleteJob: (job: Job) => void;
}

export function JobsView({
  jobs,
  onCreateJob,
  onEditJob,
  onToggleJob,
  onTriggerJob,
  onDeleteJob,
}: JobsViewProps) {
  const [search, setSearch] = useState('');
  const [statusFilter, setStatusFilter] = useState<'all' | 'enabled' | 'disabled'>('all');
  const [execFilter, setExecFilter] = useState<'all' | 'shell' | 'http'>('all');

  const filtered = useMemo(() => {
    const q = search.trim().toLowerCase();
    return jobs.filter((job) => {
      if (statusFilter === 'enabled' && !job.enabled) return false;
      if (statusFilter === 'disabled' && job.enabled) return false;
      if (execFilter !== 'all' && normStatus(job.executor_type) !== execFilter) return false;
      if (q) {
        const hay = [job.name, job.description, job.cron_expr, job.target_group, ...job.target_tags]
          .filter(Boolean)
          .join(' ')
          .toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });
  }, [jobs, search, statusFilter, execFilter]);

  return (
    <section className="view active" aria-labelledby="page-title">
      <div className="toolbar">
        <div className="toolbar-filters">
          <div className="search-box">
            <IconSearch />
            <input
              type="search"
              placeholder="Search jobs…"
              autoComplete="off"
              value={search}
              onChange={(ev) => setSearch(ev.target.value)}
            />
          </div>
          <select
            className="select-sm"
            aria-label="Filter jobs by status"
            value={statusFilter}
            onChange={(ev) => setStatusFilter(ev.target.value as 'all' | 'enabled' | 'disabled')}
          >
            <option value="all">All statuses</option>
            <option value="enabled">Enabled</option>
            <option value="disabled">Disabled</option>
          </select>
          <select
            className="select-sm"
            aria-label="Filter jobs by executor"
            value={execFilter}
            onChange={(ev) => setExecFilter(ev.target.value as 'all' | 'shell' | 'http')}
          >
            <option value="all">All executors</option>
            <option value="shell">Shell</option>
            <option value="http">HTTP</option>
          </select>
        </div>
        <button className="btn btn-primary btn-sm" id="btn-new-job" type="button" onClick={onCreateJob}>
          + Create Job
        </button>
      </div>

      <div className="panel panel-bento">
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Job</th>
                <th>Schedule</th>
                <th>Next Fire</th>
                <th>Executor</th>
                <th>Group / Tags</th>
                <th>Status</th>
                <th className="col-actions">Actions</th>
              </tr>
            </thead>
            <tbody>
              {filtered.length === 0 ? (
                <tr>
                  <td colSpan={7} className="empty-cell">
                    {jobs.length === 0 ? 'No jobs created yet.' : 'No jobs match the current filters.'}
                  </td>
                </tr>
              ) : (
                filtered.map((job) => {
                  const scheduleLabel =
                    job.schedule_kind === 'cron'
                      ? job.cron_expr || '—'
                      : job.schedule_kind === 'once'
                        ? formatDateTime(job.run_at)
                        : 'manual';

                  return (
                    <tr key={job.id}>
                      <td>
                        <div className="cell-primary">{job.name}</div>
                        {job.description ? (
                          <div className="cell-sub" title={job.description}>
                            {job.description}
                          </div>
                        ) : null}
                      </td>
                      <td>
                        <span className="mono">{scheduleLabel}</span>
                        <div className="cell-sub">{job.timezone || 'UTC'}</div>
                      </td>
                      <td title={formatDateTime(job.next_fire_at)}>
                        {job.enabled && job.next_fire_at ? formatRelative(job.next_fire_at) : '—'}
                      </td>
                      <td>
                        <div className="tag-list">
                          <span className="tag">{job.executor_type}</span>
                          {job.dispatch_mode === 'shard' ? (
                            <span className="tag">shard ×{job.shard_total}</span>
                          ) : job.dispatch_mode === 'broadcast' ? (
                            <span className="tag">broadcast</span>
                          ) : null}
                        </div>
                      </td>
                      <td>
                        <div>{job.target_group || 'default'}</div>
                        {job.target_tags.length > 0 ? (
                          <div className="tag-list" style={{ marginTop: 4 }}>
                            {job.target_tags.map((tag) => (
                              <span key={tag} className="tag">
                                {tag}
                              </span>
                            ))}
                          </div>
                        ) : null}
                      </td>
                      <td>
                        <label className="switch">
                          <input
                            type="checkbox"
                            checked={job.enabled}
                            onChange={(ev) => onToggleJob(job, ev.target.checked)}
                          />
                          <span className="switch-track" />
                          <span className="switch-label">{job.enabled ? 'enabled' : 'disabled'}</span>
                        </label>
                      </td>
                      <td className="col-actions">
                        <div className="actions-cell">
                          <button
                            type="button"
                            className="btn btn-ghost btn-xs"
                            onClick={() => onTriggerJob(job)}
                          >
                            Run
                          </button>
                          <button
                            type="button"
                            className="btn btn-ghost btn-xs"
                            onClick={() => onEditJob(job)}
                          >
                            Edit
                          </button>
                          <button
                            type="button"
                            className="icon-btn icon-btn-inline danger"
                            title="Delete job"
                            aria-label={`Delete ${job.name}`}
                            onClick={() => onDeleteJob(job)}
                          >
                            <IconTrash />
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
