import { type FormEvent, useCallback, useEffect, useMemo, useState } from 'react';
import { api } from '../api/client';
import type {
  Backfill,
  BackfillOrder,
  Job,
  TargetKind,
  ToastKind,
  Workflow,
} from '../types/api';
import {
  formatDateTime,
  formatRelative,
  fromDatetimeLocalValue,
  shortId,
  toDatetimeLocalValue,
} from '../utils/format';
import { IconClose, IconPlus } from './Icons';

interface BackfillsViewProps {
  namespace: string;
  jobs: Job[];
  workflows: Workflow[];
  draftTarget: { targetKind: TargetKind; targetId: string } | null;
  onClearDraft: () => void;
  toast: (message: string, kind?: ToastKind) => void;
}

export function BackfillsView({
  namespace,
  jobs,
  workflows,
  draftTarget,
  onClearDraft,
  toast,
}: BackfillsViewProps) {
  const [backfills, setBackfills] = useState<Backfill[]>([]);
  const [loading, setLoading] = useState(true);
  const [modalOpen, setModalOpen] = useState(false);

  const [targetKind, setTargetKind] = useState<TargetKind>('workflow');
  const [targetId, setTargetId] = useState('');
  const [startTime, setStartTime] = useState(() =>
    toDatetimeLocalValue(new Date(Date.now() - 24 * 3600 * 1000).toISOString())
  );
  const [endTime, setEndTime] = useState(() => toDatetimeLocalValue(new Date().toISOString()));
  const [orderDir, setOrderDir] = useState<BackfillOrder>('asc');
  const [maxActiveRuns, setMaxActiveRuns] = useState(2);
  const [reprocessExisting, setReprocessExisting] = useState(false);
  const [paramsText, setParamsText] = useState('{}');
  const [submitting, setSubmitting] = useState(false);

  const cronJobs = useMemo(() => jobs.filter((j) => j.schedule_kind === 'cron'), [jobs]);
  const cronWorkflows = useMemo(
    () => workflows.filter((w) => w.schedule_kind === 'cron'),
    [workflows]
  );

  const jobsById = useMemo(() => new Map(jobs.map((j) => [j.id, j])), [jobs]);
  const workflowsById = useMemo(() => new Map(workflows.map((w) => [w.id, w])), [workflows]);

  const loadBackfills = useCallback(async () => {
    try {
      const res = await api.listBackfills(namespace);
      setBackfills(Array.isArray(res?.items) ? res.items : []);
    } catch (err) {
      toast(`Failed to load backfills: ${(err as Error).message}`, 'error');
    } finally {
      setLoading(false);
    }
  }, [namespace, toast]);

  useEffect(() => {
    void loadBackfills();
    const timer = window.setInterval(() => void loadBackfills(), 5000);
    return () => window.clearInterval(timer);
  }, [loadBackfills]);

  useEffect(() => {
    if (!draftTarget) return;
    setTargetKind(draftTarget.targetKind);
    setTargetId(draftTarget.targetId);
    setModalOpen(true);
    onClearDraft();
  }, [draftTarget, onClearDraft]);

  const stats = useMemo(() => {
    let active = 0;
    let completed = 0;
    for (const bf of backfills) {
      if (bf.status === 'pending' || bf.status === 'running') active += 1;
      if (bf.status === 'completed') completed += 1;
    }
    return { active, completed, total: backfills.length };
  }, [backfills]);

  const openModal = () => {
    if (cronWorkflows.length > 0) {
      setTargetKind('workflow');
      setTargetId(cronWorkflows[0].id);
    } else if (cronJobs.length > 0) {
      setTargetKind('job');
      setTargetId(cronJobs[0].id);
    } else {
      setTargetKind('workflow');
      setTargetId('');
    }
    setModalOpen(true);
  };

  const handleSubmit = async (ev: FormEvent) => {
    ev.preventDefault();
    const startIso = fromDatetimeLocalValue(startTime);
    const endIso = fromDatetimeLocalValue(endTime);
    if (!targetId) {
      toast('Select a cron-scheduled job or workflow.', 'error');
      return;
    }
    if (!startIso || !endIso) {
      toast('Provide valid start and end timestamps.', 'error');
      return;
    }

    let paramsOverride: Record<string, unknown> = {};
    try {
      const parsed = JSON.parse(paramsText.trim() || '{}');
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
        toast('params_override must be a JSON object.', 'error');
        return;
      }
      paramsOverride = parsed as Record<string, unknown>;
    } catch (err) {
      toast(`Invalid params_override JSON: ${(err as Error).message}`, 'error');
      return;
    }

    setSubmitting(true);
    try {
      const bf = await api.createBackfill({
        target_kind: targetKind,
        target_id: targetId,
        start_time: startIso,
        end_time: endIso,
        order_dir: orderDir,
        max_active_runs: Math.min(32, Math.max(1, maxActiveRuns)),
        reprocess_existing: reprocessExisting,
        params_override: paramsOverride,
      });
      toast(`Created backfill (${bf.total_slots} slots)`, 'success');
      setModalOpen(false);
      await loadBackfills();
    } catch (err) {
      toast(`Failed to create backfill: ${(err as Error).message}`, 'error');
    } finally {
      setSubmitting(false);
    }
  };

  const handleCancel = async (bf: Backfill) => {
    try {
      await api.cancelBackfill(bf.id);
      toast(`Canceled backfill ${shortId(bf.id)}`, 'info');
      await loadBackfills();
    } catch (err) {
      toast(`Failed to cancel backfill: ${(err as Error).message}`, 'error');
    }
  };

  const candidates = targetKind === 'workflow' ? cronWorkflows : cronJobs;

  const resolveName = (bf: Backfill) => {
    if (bf.target_kind === 'workflow') return workflowsById.get(bf.target_id)?.name ?? shortId(bf.target_id);
    return jobsById.get(bf.target_id)?.name ?? shortId(bf.target_id);
  };

  return (
    <div className="view-stack">
      <div className="toolbar">
        <div className="inline-stats">
          <span>
            Active <strong className="mono">{stats.active}</strong>
          </span>
          <span>
            Completed <strong className="mono">{stats.completed}</strong>
          </span>
          <span>
            Total <strong className="mono">{stats.total}</strong>
          </span>
        </div>
        <button type="button" className="btn btn-primary btn-sm" onClick={openModal}>
          <IconPlus size={13} />
          New Backfill
        </button>
      </div>

      <section className="panel">
        {loading ? (
          <div className="empty-state">Loading backfills…</div>
        ) : backfills.length === 0 ? (
          <div className="empty-state">
            <p>No backfills in namespace &ldquo;{namespace}&rdquo;.</p>
            <button type="button" className="btn btn-primary btn-sm" onClick={openModal}>
              <IconPlus size={13} />
              Create Backfill
            </button>
          </div>
        ) : (
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Target</th>
                  <th>Window</th>
                  <th>Status</th>
                  <th style={{ minWidth: 180 }}>Progress</th>
                  <th>Order / Cap</th>
                  <th>Created</th>
                  <th className="col-actions">Actions</th>
                </tr>
              </thead>
              <tbody>
                {backfills.map((bf) => {
                  const done = bf.completed_slots + bf.failed_slots + bf.skipped_slots;
                  const pct = bf.total_slots > 0 ? Math.min(100, Math.round((done / bf.total_slots) * 100)) : 0;
                  const canCancel = bf.status === 'pending' || bf.status === 'running';
                  return (
                    <tr key={bf.id}>
                      <td>
                        <div className="cell-title">
                          {resolveName(bf)}{' '}
                          <span className={bf.target_kind === 'workflow' ? 'chip pill-wf' : 'chip'}>
                            {bf.target_kind}
                          </span>
                        </div>
                        <div className="cell-sub mono">{shortId(bf.id)}</div>
                      </td>
                      <td className="mono">
                        <div>{formatDateTime(bf.start_time)}</div>
                        <div className="cell-sub">→ {formatDateTime(bf.end_time)}</div>
                      </td>
                      <td>
                        <span className={`badge status-${bf.status}`}>{bf.status}</span>
                      </td>
                      <td>
                        <div className="progress-track">
                          <div
                            className={`progress-fill${bf.failed_slots > 0 ? ' has-err' : ''}`}
                            style={{ width: `${pct}%` }}
                          />
                        </div>
                        <div className="progress-meta mono">
                          <span>
                            {done}/{bf.total_slots} ({pct}%)
                          </span>
                          {bf.failed_slots > 0 ? (
                            <span className="err-text">{bf.failed_slots} failed</span>
                          ) : null}
                          {bf.skipped_slots > 0 ? (
                            <span className="muted">{bf.skipped_slots} skipped</span>
                          ) : null}
                        </div>
                      </td>
                      <td className="mono">
                        {bf.order_dir} · max {bf.max_active_runs}
                      </td>
                      <td className="muted">{formatRelative(bf.created_at)}</td>
                      <td className="col-actions">
                        {canCancel ? (
                          <button
                            type="button"
                            className="btn btn-sm btn-danger"
                            onClick={() => void handleCancel(bf)}
                          >
                            Cancel
                          </button>
                        ) : (
                          <span className="muted">—</span>
                        )}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </section>

      {modalOpen ? (
        <div className="modal-backdrop" role="dialog" aria-modal="true">
          <div className="modal" style={{ maxWidth: 520 }}>
            <div className="modal-header">
              <h2>Create Backfill</h2>
              <button
                type="button"
                className="icon-btn"
                aria-label="Close"
                onClick={() => setModalOpen(false)}
              >
                <IconClose size={15} />
              </button>
            </div>
            <form onSubmit={(ev) => void handleSubmit(ev)}>
              <div className="modal-body">
                <div className="field-row">
                  <label className="field">
                    <span>Target Kind</span>
                    <select
                      value={targetKind}
                      onChange={(ev) => {
                        const next = ev.target.value as TargetKind;
                        setTargetKind(next);
                        const list = next === 'workflow' ? cronWorkflows : cronJobs;
                        setTargetId(list[0]?.id ?? '');
                      }}
                    >
                      <option value="workflow">Workflow</option>
                      <option value="job">Job</option>
                    </select>
                  </label>
                  <label className="field">
                    <span>Cron Target</span>
                    <select
                      value={targetId}
                      onChange={(ev) => setTargetId(ev.target.value)}
                      required
                    >
                      {candidates.length === 0 ? (
                        <option value="">No cron-scheduled {targetKind}s</option>
                      ) : (
                        candidates.map((item) => (
                          <option key={item.id} value={item.id}>
                            {item.name} ({item.cron_expr})
                          </option>
                        ))
                      )}
                    </select>
                  </label>
                </div>

                <div className="field-row">
                  <label className="field">
                    <span>Start Time</span>
                    <input
                      type="datetime-local"
                      className="mono"
                      value={startTime}
                      onChange={(ev) => setStartTime(ev.target.value)}
                      required
                    />
                  </label>
                  <label className="field">
                    <span>End Time</span>
                    <input
                      type="datetime-local"
                      className="mono"
                      value={endTime}
                      onChange={(ev) => setEndTime(ev.target.value)}
                      required
                    />
                  </label>
                </div>

                <div className="field-row">
                  <label className="field">
                    <span>Order</span>
                    <select
                      value={orderDir}
                      onChange={(ev) => setOrderDir(ev.target.value as BackfillOrder)}
                    >
                      <option value="asc">Oldest first (asc)</option>
                      <option value="desc">Newest first (desc)</option>
                    </select>
                  </label>
                  <label className="field">
                    <span>Max Active Runs (1–32)</span>
                    <input
                      type="number"
                      min={1}
                      max={32}
                      value={maxActiveRuns}
                      onChange={(ev) => setMaxActiveRuns(Number(ev.target.value) || 1)}
                    />
                  </label>
                </div>

                <label className="checkbox-row">
                  <input
                    type="checkbox"
                    checked={reprocessExisting}
                    onChange={(ev) => setReprocessExisting(ev.target.checked)}
                  />
                  <span>Reprocess slots that already have executions</span>
                </label>

                <label className="field">
                  <span>Params Override (JSON)</span>
                  <textarea
                    className="mono"
                    rows={3}
                    value={paramsText}
                    onChange={(ev) => setParamsText(ev.target.value)}
                  />
                </label>
              </div>
              <div className="modal-footer">
                <button type="button" className="btn" onClick={() => setModalOpen(false)}>
                  Cancel
                </button>
                <button
                  type="submit"
                  className="btn btn-primary"
                  disabled={submitting || candidates.length === 0}
                >
                  {submitting ? 'Creating…' : 'Create Backfill'}
                </button>
              </div>
            </form>
          </div>
        </div>
      ) : null}
    </div>
  );
}
