import { type FormEvent, useCallback, useEffect, useMemo, useState } from 'react';
import { api } from '../api/client';
import type {
  Job,
  TargetKind,
  ToastKind,
  WebhookTrigger,
  Workflow,
  WorkflowDetail,
  WorkflowPayload,
  WorkflowTrigger,
  WorkflowTriggerStatus,
  WorkflowVersion,
} from '../types/api';
import { formatDateTime, formatRelative, shortId } from '../utils/format';
import { DagEditor } from './DagEditor';
import {
  IconBackfill,
  IconClose,
  IconPlay,
  IconPlus,
  IconSearch,
  IconTrash,
  IconWebhook,
} from './Icons';

interface WorkflowsViewProps {
  namespace: string;
  workflows: Workflow[];
  jobs: Job[];
  onRefresh: () => Promise<void>;
  onOpenExecution: (executionId: string) => void;
  onStartBackfill: (workflowId: string) => void;
  toast: (message: string, kind?: ToastKind) => void;
}

function summarizeVersionDiff(base: WorkflowVersion, target: WorkflowVersion) {
  const baseNodes = new Map((base.dag_json.nodes ?? []).map((n) => [n.key, n]));
  const targetNodes = new Map((target.dag_json.nodes ?? []).map((n) => [n.key, n]));
  const addedNodes: string[] = [];
  const removedNodes: string[] = [];
  const changedNodes: string[] = [];

  for (const [key, node] of targetNodes.entries()) {
    const prev = baseNodes.get(key);
    if (!prev) addedNodes.push(key);
    else if (JSON.stringify(prev) !== JSON.stringify(node)) changedNodes.push(key);
  }
  for (const key of baseNodes.keys()) {
    if (!targetNodes.has(key)) removedNodes.push(key);
  }

  const baseEdges = new Set(
    (base.dag_json.edges ?? []).map((e) => `${e.from}->${e.to}:${e.condition}:${e.expr ?? ''}`)
  );
  const targetEdges = new Set(
    (target.dag_json.edges ?? []).map((e) => `${e.from}->${e.to}:${e.condition}:${e.expr ?? ''}`)
  );
  const addedEdges = [...targetEdges].filter((e) => !baseEdges.has(e));
  const removedEdges = [...baseEdges].filter((e) => !targetEdges.has(e));

  return { addedNodes, removedNodes, changedNodes, addedEdges, removedEdges };
}

export function WorkflowsView({
  namespace,
  workflows,
  jobs,
  onRefresh,
  onOpenExecution,
  onStartBackfill,
  toast,
}: WorkflowsViewProps) {
  const [subTab, setSubTab] = useState<'workflows' | 'triggers'>('workflows');
  const [search, setSearch] = useState('');

  const [editorOpen, setEditorOpen] = useState(false);
  const [editingDetail, setEditingDetail] = useState<WorkflowDetail | null>(null);

  const [versionsTarget, setVersionsTarget] = useState<Workflow | null>(null);
  const [versions, setVersions] = useState<WorkflowVersion[]>([]);
  const [versionsLoading, setVersionsLoading] = useState(false);
  const [baseVersionNo, setBaseVersionNo] = useState<number | null>(null);
  const [compareVersionNo, setCompareVersionNo] = useState<number | null>(null);

  const [webhooks, setWebhooks] = useState<WebhookTrigger[]>([]);
  const [wfTriggers, setWfTriggers] = useState<WorkflowTrigger[]>([]);
  const [triggersLoading, setTriggersLoading] = useState(false);

  const [webhookModalOpen, setWebhookModalOpen] = useState(false);
  const [whName, setWhName] = useState('');
  const [whTargetKind, setWhTargetKind] = useState<TargetKind>('workflow');
  const [whTargetId, setWhTargetId] = useState('');
  const [whSecret, setWhSecret] = useState('');
  const [createdToken, setCreatedToken] = useState<string | null>(null);

  const [eventModalOpen, setEventModalOpen] = useState(false);
  const [evName, setEvName] = useState('');
  const [evSourceKind, setEvSourceKind] = useState<TargetKind>('workflow');
  const [evSourceId, setEvSourceId] = useState('');
  const [evOnStatus, setEvOnStatus] = useState<WorkflowTriggerStatus>('succeeded');
  const [evTargetWfId, setEvTargetWfId] = useState('');

  const jobsById = useMemo(() => {
    const m = new Map<string, Job>();
    for (const j of jobs) m.set(j.id, j);
    return m;
  }, [jobs]);

  const workflowsById = useMemo(() => {
    const m = new Map<string, Workflow>();
    for (const w of workflows) m.set(w.id, w);
    return m;
  }, [workflows]);

  const filteredWorkflows = useMemo(() => {
    const q = search.trim().toLowerCase();
    if (!q) return workflows;
    return workflows.filter(
      (wf) =>
        wf.name.toLowerCase().includes(q) || (wf.description || '').toLowerCase().includes(q)
    );
  }, [workflows, search]);

  const loadTriggers = useCallback(async () => {
    setTriggersLoading(true);
    try {
      const [whRes, wtRes] = await Promise.all([
        api.listWebhookTriggers(namespace),
        api.listWorkflowTriggers(namespace),
      ]);
      setWebhooks(Array.isArray(whRes?.items) ? whRes.items : []);
      setWfTriggers(Array.isArray(wtRes?.items) ? wtRes.items : []);
    } catch (err) {
      toast(`Failed to load triggers: ${(err as Error).message}`, 'error');
    } finally {
      setTriggersLoading(false);
    }
  }, [namespace, toast]);

  useEffect(() => {
    if (subTab === 'triggers') {
      void loadTriggers();
    }
  }, [subTab, loadTriggers]);

  const resolveTargetName = (kind: TargetKind, id: string) => {
    if (kind === 'job') return jobsById.get(id)?.name ?? shortId(id);
    return workflowsById.get(id)?.name ?? shortId(id);
  };

  const openNewWorkflow = () => {
    setEditingDetail(null);
    setEditorOpen(true);
  };

  const openEditWorkflow = async (wf: Workflow) => {
    try {
      const detail = await api.getWorkflow(wf.id);
      setEditingDetail(detail);
      setEditorOpen(true);
    } catch (err) {
      toast(`Failed to load workflow DAG: ${(err as Error).message}`, 'error');
    }
  };

  const handleSaveWorkflow = async (payload: WorkflowPayload, editingId: string | null) => {
    if (editingId) {
      const updated = await api.updateWorkflow(editingId, payload);
      toast(
        `Saved "${updated.workflow.name}" (v${updated.active_version.version})`,
        'success'
      );
    } else {
      const created = await api.createWorkflow(payload);
      toast(`Created workflow "${created.workflow.name}"`, 'success');
    }
    await onRefresh();
  };

  const handleToggleWorkflow = async (wf: Workflow, nextEnabled: boolean) => {
    try {
      if (nextEnabled) await api.enableWorkflow(wf.id);
      else await api.disableWorkflow(wf.id);
      toast(`${nextEnabled ? 'Enabled' : 'Disabled'} workflow "${wf.name}"`, 'info');
      await onRefresh();
    } catch (err) {
      toast(`Failed to update workflow: ${(err as Error).message}`, 'error');
    }
  };

  const handleTriggerWorkflow = async (wf: Workflow) => {
    try {
      const exec = await api.triggerWorkflow(wf.id, {});
      toast(`Triggered "${wf.name}" (${shortId(exec.id)})`, 'success');
      await onRefresh();
      if (exec?.id) onOpenExecution(exec.id);
    } catch (err) {
      toast(`Failed to trigger workflow: ${(err as Error).message}`, 'error');
    }
  };

  const handleDeleteWorkflow = async (wf: Workflow) => {
    if (!window.confirm(`Delete workflow "${wf.name}"? Existing executions will remain.`)) return;
    try {
      await api.deleteWorkflow(wf.id);
      toast(`Deleted workflow "${wf.name}"`, 'success');
      await onRefresh();
    } catch (err) {
      toast(`Failed to delete workflow: ${(err as Error).message}`, 'error');
    }
  };

  const openVersions = async (wf: Workflow) => {
    setVersionsTarget(wf);
    setVersionsLoading(true);
    setVersions([]);
    try {
      const res = await api.listWorkflowVersions(wf.id);
      const list = Array.isArray(res?.items) ? res.items : [];
      setVersions(list);
      if (list.length >= 2) {
        setCompareVersionNo(list[0].version);
        setBaseVersionNo(list[1].version);
      } else if (list.length === 1) {
        setCompareVersionNo(list[0].version);
        setBaseVersionNo(list[0].version);
      } else {
        setCompareVersionNo(null);
        setBaseVersionNo(null);
      }
    } catch (err) {
      toast(`Failed to load versions: ${(err as Error).message}`, 'error');
    } finally {
      setVersionsLoading(false);
    }
  };

  const baseVer = versions.find((v) => v.version === baseVersionNo) ?? null;
  const compareVer = versions.find((v) => v.version === compareVersionNo) ?? null;
  const versionDiff =
    baseVer && compareVer ? summarizeVersionDiff(baseVer, compareVer) : null;

  const handleCreateWebhook = async (ev: FormEvent) => {
    ev.preventDefault();
    if (!whName.trim() || !whTargetId) {
      toast('Name and target are required.', 'error');
      return;
    }
    try {
      const res = await api.createWebhookTrigger({
        namespace,
        name: whName.trim(),
        target_kind: whTargetKind,
        target_id: whTargetId,
        signing_secret: whSecret.trim() || null,
        enabled: true,
      });
      setCreatedToken(res.token);
      toast(`Created webhook "${res.trigger.name}"`, 'success');
      await loadTriggers();
    } catch (err) {
      toast(`Failed to create webhook: ${(err as Error).message}`, 'error');
    }
  };

  const handleCreateEventTrigger = async (ev: FormEvent) => {
    ev.preventDefault();
    if (!evName.trim() || !evSourceId || !evTargetWfId) {
      toast('All fields are required.', 'error');
      return;
    }
    try {
      await api.createWorkflowTrigger({
        namespace,
        name: evName.trim(),
        source_kind: evSourceKind,
        source_id: evSourceId,
        on_status: evOnStatus,
        target_workflow_id: evTargetWfId,
        enabled: true,
      });
      setEventModalOpen(false);
      setEvName('');
      toast('Created cross-workflow trigger', 'success');
      await loadTriggers();
    } catch (err) {
      toast(`Failed to create trigger: ${(err as Error).message}`, 'error');
    }
  };

  const webhookInvokeUrl = createdToken
    ? `${window.location.origin}${window.location.pathname.replace(/\/$/, '')}/api/v1/triggers/webhook/${createdToken}`
    : '';

  return (
    <div className="view-stack">
      <div className="toolbar">
        <div className="segmented">
          <button
            type="button"
            className={subTab === 'workflows' ? 'active' : ''}
            onClick={() => setSubTab('workflows')}
          >
            Workflows ({workflows.length})
          </button>
          <button
            type="button"
            className={subTab === 'triggers' ? 'active' : ''}
            onClick={() => setSubTab('triggers')}
          >
            <IconWebhook size={13} />
            Triggers
          </button>
        </div>

        {subTab === 'workflows' ? (
          <div className="toolbar-right">
            <div className="search-wrap">
              <IconSearch size={14} />
              <input
                type="search"
                placeholder="Filter workflows…"
                value={search}
                onChange={(ev) => setSearch(ev.target.value)}
              />
            </div>
            <button type="button" className="btn btn-primary btn-sm" onClick={openNewWorkflow}>
              <IconPlus size={13} />
              New Workflow
            </button>
          </div>
        ) : (
          <div className="toolbar-right">
            <button
              type="button"
              className="btn btn-sm"
              onClick={() => {
                setCreatedToken(null);
                setWhName('');
                setWhSecret('');
                setWhTargetKind('workflow');
                setWhTargetId(workflows[0]?.id ?? '');
                setWebhookModalOpen(true);
              }}
            >
              <IconPlus size={13} />
              New Webhook
            </button>
            <button
              type="button"
              className="btn btn-primary btn-sm"
              onClick={() => {
                setEvName('');
                setEvSourceKind('workflow');
                setEvSourceId(workflows[0]?.id ?? '');
                setEvTargetWfId(workflows[0]?.id ?? '');
                setEvOnStatus('succeeded');
                setEventModalOpen(true);
              }}
            >
              <IconPlus size={13} />
              New Event Trigger
            </button>
          </div>
        )}
      </div>

      {subTab === 'workflows' ? (
        <section className="panel">
          {filteredWorkflows.length === 0 ? (
            <div className="empty-state">
              <p>No workflows in namespace &ldquo;{namespace}&rdquo;.</p>
              <button type="button" className="btn btn-primary btn-sm" onClick={openNewWorkflow}>
                <IconPlus size={13} />
                Create DAG Workflow
              </button>
            </div>
          ) : (
            <div className="table-wrap">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Workflow</th>
                    <th>Version</th>
                    <th>Schedule</th>
                    <th>Concurrency</th>
                    <th>Next Run</th>
                    <th>Enabled</th>
                    <th className="col-actions">Actions</th>
                  </tr>
                </thead>
                <tbody>
                  {filteredWorkflows.map((wf) => (
                    <tr key={wf.id}>
                      <td>
                        <div className="cell-title">{wf.name}</div>
                        {wf.description ? <div className="cell-sub">{wf.description}</div> : null}
                      </td>
                      <td>
                        <span className="chip mono">v{wf.active_version}</span>
                      </td>
                      <td className="mono">
                        {wf.schedule_kind === 'cron'
                          ? `${wf.cron_expr} (${wf.timezone})`
                          : wf.schedule_kind === 'once'
                            ? formatDateTime(wf.run_at)
                            : 'manual'}
                      </td>
                      <td>
                        <span className="chip">{wf.concurrency_policy}</span>
                      </td>
                      <td className="muted">
                        {wf.next_fire_at ? formatRelative(wf.next_fire_at) : '—'}
                      </td>
                      <td>
                        <button
                          type="button"
                          className={`switch${wf.enabled ? ' on' : ''}`}
                          role="switch"
                          aria-checked={wf.enabled}
                          aria-label={`Toggle ${wf.name}`}
                          onClick={() => void handleToggleWorkflow(wf, !wf.enabled)}
                        />
                      </td>
                      <td className="col-actions">
                        <div className="row-actions">
                          <button
                            type="button"
                            className="btn btn-sm"
                            title="Trigger manual run"
                            onClick={() => void handleTriggerWorkflow(wf)}
                          >
                            <IconPlay size={12} />
                            Run
                          </button>
                          <button
                            type="button"
                            className="btn btn-sm"
                            onClick={() => void openEditWorkflow(wf)}
                          >
                            Edit DAG
                          </button>
                          <button
                            type="button"
                            className="btn btn-sm"
                            onClick={() => void openVersions(wf)}
                          >
                            Versions
                          </button>
                          {wf.schedule_kind === 'cron' ? (
                            <button
                              type="button"
                              className="btn btn-sm"
                              title="Backfill historical runs"
                              onClick={() => onStartBackfill(wf.id)}
                            >
                              <IconBackfill size={12} />
                            </button>
                          ) : null}
                          <button
                            type="button"
                            className="icon-btn danger"
                            title="Delete workflow"
                            onClick={() => void handleDeleteWorkflow(wf)}
                          >
                            <IconTrash size={14} />
                          </button>
                        </div>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>
      ) : (
        <div className="view-stack">
          <section className="panel">
            <div className="panel-header">
              <h2>Inbound Webhooks</h2>
            </div>
            {triggersLoading ? (
              <div className="empty-state">Loading triggers…</div>
            ) : webhooks.length === 0 ? (
              <div className="empty-state">No webhook triggers configured.</div>
            ) : (
              <div className="table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Name</th>
                      <th>Target</th>
                      <th>Token Prefix</th>
                      <th>Signature</th>
                      <th>Created</th>
                      <th className="col-actions">Actions</th>
                    </tr>
                  </thead>
                  <tbody>
                    {webhooks.map((wh) => (
                      <tr key={wh.id}>
                        <td className="cell-title">{wh.name}</td>
                        <td>
                          <span className="chip">{wh.target_kind}</span>{' '}
                          {resolveTargetName(wh.target_kind, wh.target_id)}
                        </td>
                        <td className="mono">{wh.token_prefix}…</td>
                        <td>
                          <span className="chip">
                            {wh.has_signing_secret ? 'HMAC-SHA256' : 'bearer only'}
                          </span>
                        </td>
                        <td className="muted">{formatRelative(wh.created_at)}</td>
                        <td className="col-actions">
                          <button
                            type="button"
                            className="icon-btn danger"
                            title="Delete webhook"
                            onClick={async () => {
                              try {
                                await api.deleteWebhookTrigger(wh.id);
                                toast(`Deleted webhook "${wh.name}"`, 'success');
                                await loadTriggers();
                              } catch (err) {
                                toast(`Delete failed: ${(err as Error).message}`, 'error');
                              }
                            }}
                          >
                            <IconTrash size={14} />
                          </button>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </section>

          <section className="panel">
            <div className="panel-header">
              <h2>Cross-Workflow Event Triggers</h2>
            </div>
            {triggersLoading ? (
              <div className="empty-state">Loading triggers…</div>
            ) : wfTriggers.length === 0 ? (
              <div className="empty-state">No cross-workflow triggers configured.</div>
            ) : (
              <div className="table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Name</th>
                      <th>Source</th>
                      <th>On Status</th>
                      <th>Target Workflow</th>
                      <th>Created</th>
                      <th className="col-actions">Actions</th>
                    </tr>
                  </thead>
                  <tbody>
                    {wfTriggers.map((tr) => (
                      <tr key={tr.id}>
                        <td className="cell-title">{tr.name}</td>
                        <td>
                          <span className="chip">{tr.source_kind}</span>{' '}
                          {resolveTargetName(tr.source_kind, tr.source_id)}
                        </td>
                        <td>
                          <span className="chip">{tr.on_status}</span>
                        </td>
                        <td>{resolveTargetName('workflow', tr.target_workflow_id)}</td>
                        <td className="muted">{formatRelative(tr.created_at)}</td>
                        <td className="col-actions">
                          <button
                            type="button"
                            className="icon-btn danger"
                            title="Delete event trigger"
                            onClick={async () => {
                              try {
                                await api.deleteWorkflowTrigger(tr.id);
                                toast(`Deleted trigger "${tr.name}"`, 'success');
                                await loadTriggers();
                              } catch (err) {
                                toast(`Delete failed: ${(err as Error).message}`, 'error');
                              }
                            }}
                          >
                            <IconTrash size={14} />
                          </button>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </section>
        </div>
      )}

      <DagEditor
        open={editorOpen}
        namespace={namespace}
        detail={editingDetail}
        onSave={handleSaveWorkflow}
        onClose={() => {
          setEditorOpen(false);
          setEditingDetail(null);
        }}
      />

      {versionsTarget ? (
        <div className="modal-backdrop" role="dialog" aria-modal="true">
          <div className="modal" style={{ maxWidth: 820 }}>
            <div className="modal-header">
              <h2>Versions — {versionsTarget.name}</h2>
              <button
                type="button"
                className="icon-btn"
                aria-label="Close"
                onClick={() => setVersionsTarget(null)}
              >
                <IconClose size={15} />
              </button>
            </div>
            <div className="modal-body">
              {versionsLoading ? (
                <div className="empty-state">Loading version history…</div>
              ) : (
                <>
                  <div className="table-wrap">
                    <table className="data-table">
                      <thead>
                        <tr>
                          <th>Version</th>
                          <th>Checksum</th>
                          <th>Nodes / Edges</th>
                          <th>Author</th>
                          <th>Created</th>
                        </tr>
                      </thead>
                      <tbody>
                        {versions.map((v) => (
                          <tr key={v.id}>
                            <td className="mono">
                              v{v.version}
                              {v.version === versionsTarget.active_version ? (
                                <span className="chip" style={{ marginLeft: 6 }}>
                                  active
                                </span>
                              ) : null}
                            </td>
                            <td className="mono muted">{v.checksum.slice(0, 12)}</td>
                            <td className="mono">
                              {v.dag_json.nodes?.length ?? 0} / {v.dag_json.edges?.length ?? 0}
                            </td>
                            <td>{v.created_by}</td>
                            <td className="muted">{formatDateTime(v.created_at)}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>

                  {versions.length >= 1 ? (
                    <div className="version-diff-box">
                      <div className="inline-row" style={{ marginBottom: 10 }}>
                        <label className="field" style={{ flex: 1 }}>
                          <span>Base Version</span>
                          <select
                            value={baseVersionNo ?? ''}
                            onChange={(ev) => setBaseVersionNo(Number(ev.target.value))}
                          >
                            {versions.map((v) => (
                              <option key={v.id} value={v.version}>
                                v{v.version}
                              </option>
                            ))}
                          </select>
                        </label>
                        <label className="field" style={{ flex: 1 }}>
                          <span>Compare Version</span>
                          <select
                            value={compareVersionNo ?? ''}
                            onChange={(ev) => setCompareVersionNo(Number(ev.target.value))}
                          >
                            {versions.map((v) => (
                              <option key={v.id} value={v.version}>
                                v{v.version}
                              </option>
                            ))}
                          </select>
                        </label>
                      </div>

                      {versionDiff ? (
                        <div className="diff-summary mono">
                          <div>
                            Added nodes: {versionDiff.addedNodes.join(', ') || 'none'}
                          </div>
                          <div>
                            Removed nodes: {versionDiff.removedNodes.join(', ') || 'none'}
                          </div>
                          <div>
                            Changed nodes: {versionDiff.changedNodes.join(', ') || 'none'}
                          </div>
                          <div>
                            Edge changes: +{versionDiff.addedEdges.length} / −
                            {versionDiff.removedEdges.length}
                          </div>
                        </div>
                      ) : null}

                      {compareVer ? (
                        <details style={{ marginTop: 10 }}>
                          <summary className="muted" style={{ cursor: 'pointer' }}>
                            Inspect v{compareVer.version} DAG JSON
                          </summary>
                          <pre className="json-pre mono">
                            {JSON.stringify(compareVer.dag_json, null, 2)}
                          </pre>
                        </details>
                      ) : null}
                    </div>
                  ) : null}
                </>
              )}
            </div>
          </div>
        </div>
      ) : null}

      {webhookModalOpen ? (
        <div className="modal-backdrop" role="dialog" aria-modal="true">
          <div className="modal" style={{ maxWidth: 480 }}>
            <div className="modal-header">
              <h2>New Webhook Trigger</h2>
              <button
                type="button"
                className="icon-btn"
                aria-label="Close"
                onClick={() => setWebhookModalOpen(false)}
              >
                <IconClose size={15} />
              </button>
            </div>
            {createdToken ? (
              <div className="modal-body">
                <p className="muted">
                  Copy this webhook URL now. The token is shown only once.
                </p>
                <pre className="json-pre mono">{webhookInvokeUrl}</pre>
                <div className="modal-footer" style={{ padding: 0, borderTop: 0 }}>
                  <button
                    type="button"
                    className="btn btn-primary"
                    onClick={() => {
                      void navigator.clipboard.writeText(webhookInvokeUrl);
                      toast('Copied webhook URL', 'info');
                    }}
                  >
                    Copy URL
                  </button>
                  <button
                    type="button"
                    className="btn"
                    onClick={() => setWebhookModalOpen(false)}
                  >
                    Done
                  </button>
                </div>
              </div>
            ) : (
              <form onSubmit={(ev) => void handleCreateWebhook(ev)}>
                <div className="modal-body">
                  <label className="field">
                    <span>Name</span>
                    <input
                      value={whName}
                      onChange={(ev) => setWhName(ev.target.value)}
                      placeholder="deploy-hook"
                      required
                    />
                  </label>
                  <div className="field-row">
                    <label className="field">
                      <span>Target Kind</span>
                      <select
                        value={whTargetKind}
                        onChange={(ev) => {
                          const next = ev.target.value as TargetKind;
                          setWhTargetKind(next);
                          setWhTargetId(
                            next === 'workflow' ? workflows[0]?.id ?? '' : jobs[0]?.id ?? ''
                          );
                        }}
                      >
                        <option value="workflow">Workflow</option>
                        <option value="job">Job</option>
                      </select>
                    </label>
                    <label className="field">
                      <span>Target</span>
                      <select
                        value={whTargetId}
                        onChange={(ev) => setWhTargetId(ev.target.value)}
                        required
                      >
                        <option value="">Select…</option>
                        {(whTargetKind === 'workflow' ? workflows : jobs).map((item) => (
                          <option key={item.id} value={item.id}>
                            {item.name}
                          </option>
                        ))}
                      </select>
                    </label>
                  </div>
                  <label className="field">
                    <span>HMAC Signing Secret (optional)</span>
                    <input
                      type="password"
                      className="mono"
                      value={whSecret}
                      onChange={(ev) => setWhSecret(ev.target.value)}
                      placeholder="Verifies X-Schedar-Signature-256"
                    />
                  </label>
                </div>
                <div className="modal-footer">
                  <button
                    type="button"
                    className="btn"
                    onClick={() => setWebhookModalOpen(false)}
                  >
                    Cancel
                  </button>
                  <button type="submit" className="btn btn-primary">
                    Create Webhook
                  </button>
                </div>
              </form>
            )}
          </div>
        </div>
      ) : null}

      {eventModalOpen ? (
        <div className="modal-backdrop" role="dialog" aria-modal="true">
          <div className="modal" style={{ maxWidth: 480 }}>
            <div className="modal-header">
              <h2>New Cross-Workflow Trigger</h2>
              <button
                type="button"
                className="icon-btn"
                aria-label="Close"
                onClick={() => setEventModalOpen(false)}
              >
                <IconClose size={15} />
              </button>
            </div>
            <form onSubmit={(ev) => void handleCreateEventTrigger(ev)}>
              <div className="modal-body">
                <label className="field">
                  <span>Name</span>
                  <input
                    value={evName}
                    onChange={(ev) => setEvName(ev.target.value)}
                    placeholder="after-ingest-run-report"
                    required
                  />
                </label>
                <div className="field-row">
                  <label className="field">
                    <span>Source Kind</span>
                    <select
                      value={evSourceKind}
                      onChange={(ev) => {
                        const next = ev.target.value as TargetKind;
                        setEvSourceKind(next);
                        setEvSourceId(
                          next === 'workflow' ? workflows[0]?.id ?? '' : jobs[0]?.id ?? ''
                        );
                      }}
                    >
                      <option value="workflow">Workflow</option>
                      <option value="job">Job</option>
                    </select>
                  </label>
                  <label className="field">
                    <span>Source</span>
                    <select
                      value={evSourceId}
                      onChange={(ev) => setEvSourceId(ev.target.value)}
                      required
                    >
                      <option value="">Select…</option>
                      {(evSourceKind === 'workflow' ? workflows : jobs).map((item) => (
                        <option key={item.id} value={item.id}>
                          {item.name}
                        </option>
                      ))}
                    </select>
                  </label>
                </div>
                <div className="field-row">
                  <label className="field">
                    <span>When Source Finishes With</span>
                    <select
                      value={evOnStatus}
                      onChange={(ev) => setEvOnStatus(ev.target.value as WorkflowTriggerStatus)}
                    >
                      <option value="succeeded">Succeeded</option>
                      <option value="failed">Failed</option>
                      <option value="any">Any status</option>
                    </select>
                  </label>
                  <label className="field">
                    <span>Trigger Workflow</span>
                    <select
                      value={evTargetWfId}
                      onChange={(ev) => setEvTargetWfId(ev.target.value)}
                      required
                    >
                      <option value="">Select…</option>
                      {workflows.map((wf) => (
                        <option key={wf.id} value={wf.id}>
                          {wf.name}
                        </option>
                      ))}
                    </select>
                  </label>
                </div>
              </div>
              <div className="modal-footer">
                <button type="button" className="btn" onClick={() => setEventModalOpen(false)}>
                  Cancel
                </button>
                <button type="submit" className="btn btn-primary">
                  Create Trigger
                </button>
              </div>
            </form>
          </div>
        </div>
      ) : null}
    </div>
  );
}
