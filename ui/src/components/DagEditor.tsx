import { type PointerEvent as ReactPointerEvent, useEffect, useMemo, useRef, useState } from 'react';
import type {
  ConcurrencyPolicy,
  DagDefinition,
  DagEdge,
  DagEdgeCondition,
  DagNode,
  DagNodeMode,
  DynamicMapEmptyPolicy,
  ExecutorType,
  ScheduleKind,
  WorkflowDetail,
  WorkflowPayload,
} from '../types/api';
import {
  autoLayoutDag,
  computeBezierEdgePath,
  createDefaultNode,
  createLinearStarterDag,
  createStarterMapReduceDag,
  defaultExecutorConfig,
  ensurePositions,
  EXECUTOR_LABELS,
  NODE_HEIGHT,
  NODE_WIDTH,
  normalizeDagForSave,
  validateDagClient,
} from '../utils/dag';
import { fromDatetimeLocalValue, toDatetimeLocalValue } from '../utils/format';
import { IconClose, IconLayout, IconPlus, IconTrash } from './Icons';

interface DagEditorProps {
  open: boolean;
  namespace: string;
  detail: WorkflowDetail | null;
  onSave: (payload: WorkflowPayload, editingId: string | null) => Promise<void>;
  onClose: () => void;
}

const EXECUTOR_TYPES: ExecutorType[] = ['shell', 'http', 'grpc', 'docker', 'k8s_job', 'sdk'];

type DragState =
  | { kind: 'pan'; startX: number; startY: number; origPanX: number; origPanY: number }
  | {
      kind: 'node';
      nodeKey: string;
      startX: number;
      startY: number;
      origX: number;
      origY: number;
    }
  | { kind: 'connect'; fromKey: string; cursorX: number; cursorY: number };

function edgeColor(condition: DagEdgeCondition, selected: boolean): string {
  if (selected) return 'var(--accent)';
  if (condition === 'on_failure') return 'var(--danger)';
  if (condition === 'always') return 'var(--warning)';
  return 'var(--line-strong)';
}

function truncateText(text: string, maxLen: number): string {
  return text.length > maxLen ? `${text.slice(0, maxLen - 1)}…` : text;
}

function parseCommandList(raw: string): string[] {
  const trimmed = raw.trim();
  if (!trimmed) return [];
  if (trimmed.startsWith('[')) {
    try {
      const parsed = JSON.parse(trimmed);
      if (Array.isArray(parsed)) return parsed.map((v) => String(v));
    } catch {
      // Fallback to whitespace split below.
    }
  }
  return trimmed.split(/\s+/).filter(Boolean);
}

function formatCommandList(val: unknown): string {
  if (Array.isArray(val)) return val.map((v) => String(v)).join(' ');
  if (typeof val === 'string') return val;
  return '';
}

export function DagEditor({ open, namespace, detail, onSave, onClose }: DagEditorProps) {
  const svgRef = useRef<SVGSVGElement | null>(null);
  const [name, setName] = useState('');
  const [description, setDescription] = useState('');
  const [enabled, setEnabled] = useState(true);
  const [scheduleKind, setScheduleKind] = useState<ScheduleKind>('none');
  const [cronExpr, setCronExpr] = useState('0 * * * *');
  const [timezone, setTimezone] = useState('UTC');
  const [runAt, setRunAt] = useState('');
  const [concurrencyPolicy, setConcurrencyPolicy] = useState<ConcurrencyPolicy>('allow');

  const [dag, setDag] = useState<DagDefinition>(() => createStarterMapReduceDag());
  const [editorMode, setEditorMode] = useState<'canvas' | 'json'>('canvas');
  const [jsonText, setJsonText] = useState('');
  const [jsonError, setJsonError] = useState<string | null>(null);

  const [selectedNodeKey, setSelectedNodeKey] = useState<string | null>(null);
  const [selectedEdgeIdx, setSelectedEdgeIdx] = useState<number | null>(null);
  const [rawCfgMode, setRawCfgMode] = useState(false);
  const [connectTargetKey, setConnectTargetKey] = useState('');

  const [pan, setPan] = useState({ x: 24, y: 24 });
  const [zoom, setZoom] = useState(1);
  const [drag, setDrag] = useState<DragState | null>(null);

  const [saving, setSaving] = useState(false);
  const [submitError, setSubmitError] = useState<string | null>(null);

  useEffect(() => {
    if (!open) return;
    setSubmitError(null);
    setJsonError(null);
    setEditorMode('canvas');
    setSelectedEdgeIdx(null);
    setRawCfgMode(false);
    setConnectTargetKey('');
    setPan({ x: 24, y: 24 });
    setZoom(1);

    if (detail) {
      const { workflow, active_version } = detail;
      setName(workflow.name);
      setDescription(workflow.description || '');
      setEnabled(workflow.enabled);
      setScheduleKind(workflow.schedule_kind);
      setCronExpr(workflow.cron_expr || '');
      setTimezone(workflow.timezone || 'UTC');
      setRunAt(toDatetimeLocalValue(workflow.run_at));
      setConcurrencyPolicy(workflow.concurrency_policy);

      const loaded = active_version.dag_json;
      const positions = ensurePositions(loaded);
      const nextDag: DagDefinition = {
        schema_version: loaded.schema_version || 1,
        nodes: Array.isArray(loaded.nodes) ? loaded.nodes : [],
        edges: Array.isArray(loaded.edges) ? loaded.edges : [],
        ui: { positions, ...(loaded.ui?.viewport !== undefined ? { viewport: loaded.ui.viewport } : {}) },
      };
      setDag(nextDag);
      setJsonText(JSON.stringify(nextDag, null, 2));
      setSelectedNodeKey(nextDag.nodes[0]?.key ?? null);
    } else {
      setName('');
      setDescription('');
      setEnabled(true);
      setScheduleKind('none');
      setCronExpr('0 * * * *');
      setTimezone('UTC');
      setRunAt('');
      setConcurrencyPolicy('allow');
      const starter = createStarterMapReduceDag();
      setDag(starter);
      setJsonText(JSON.stringify(starter, null, 2));
      setSelectedNodeKey(starter.nodes[0]?.key ?? null);
    }
  }, [open, detail]);

  const positions = useMemo(() => ensurePositions(dag), [dag]);
  const validationErrors = useMemo(() => validateDagClient(dag), [dag]);

  const selectedNode = useMemo(
    () => (selectedNodeKey ? dag.nodes.find((n) => n.key === selectedNodeKey) ?? null : null),
    [dag.nodes, selectedNodeKey]
  );

  const selectedEdge = useMemo(
    () => (selectedEdgeIdx !== null ? dag.edges[selectedEdgeIdx] ?? null : null),
    [dag.edges, selectedEdgeIdx]
  );

  const upstreamNodeKeys = useMemo(() => {
    if (!selectedNodeKey) return [];
    return dag.edges.filter((e) => e.to === selectedNodeKey).map((e) => e.from);
  }, [dag.edges, selectedNodeKey]);

  const availableConnectTargets = useMemo(() => {
    if (!selectedNodeKey) return [];
    const existing = new Set(
      dag.edges.filter((e) => e.from === selectedNodeKey).map((e) => e.to)
    );
    return dag.nodes.filter((n) => n.key !== selectedNodeKey && !existing.has(n.key));
  }, [dag.nodes, dag.edges, selectedNodeKey]);

  if (!open) return null;

  const updateDag = (updater: (prev: DagDefinition) => DagDefinition) => {
    setDag((prev) => {
      const next = updater(prev);
      return next;
    });
  };

  const toCanvasCoords = (clientX: number, clientY: number) => {
    const rect = svgRef.current?.getBoundingClientRect();
    if (!rect) return { x: 0, y: 0 };
    return {
      x: (clientX - rect.left - pan.x) / zoom,
      y: (clientY - rect.top - pan.y) / zoom,
    };
  };

  const addNode = (executorType: ExecutorType, mode: DagNodeMode = 'normal') => {
    const existingKeys = dag.nodes.map((n) => n.key);
    const node = createDefaultNode(executorType, existingKeys, mode);
    const x = 60 + (dag.nodes.length % 4) * 260;
    const y = 60 + Math.floor(dag.nodes.length / 4) * 120;
    updateDag((prev) => ({
      ...prev,
      nodes: [...prev.nodes, node],
      ui: {
        positions: { ...ensurePositions(prev), [node.key]: { x, y } },
        ...(prev.ui?.viewport !== undefined ? { viewport: prev.ui.viewport } : {}),
      },
    }));
    setSelectedNodeKey(node.key);
    setSelectedEdgeIdx(null);
  };

  const loadTemplate = (kind: 'mapreduce' | 'linear') => {
    if (
      dag.nodes.length > 0 &&
      !window.confirm('Replace the current canvas nodes and edges with this template?')
    ) {
      return;
    }
    const tpl = kind === 'mapreduce' ? createStarterMapReduceDag() : createLinearStarterDag();
    setDag(tpl);
    setJsonText(JSON.stringify(tpl, null, 2));
    setSelectedNodeKey(tpl.nodes[0]?.key ?? null);
    setSelectedEdgeIdx(null);
    setPan({ x: 24, y: 24 });
    setZoom(1);
  };

  const handleAutoLayout = () => {
    updateDag((prev) => ({
      ...prev,
      ui: {
        positions: autoLayoutDag(prev),
        ...(prev.ui?.viewport !== undefined ? { viewport: prev.ui.viewport } : {}),
      },
    }));
    setPan({ x: 24, y: 24 });
    setZoom(1);
  };

  const addEdge = (from: string, to: string) => {
    if (from === to) return;
    updateDag((prev) => {
      if (prev.edges.some((e) => e.from === from && e.to === to)) return prev;
      return {
        ...prev,
        edges: [...prev.edges, { from, to, condition: 'on_success', expr: null }],
      };
    });
  };

  const deleteNode = (key: string) => {
    updateDag((prev) => {
      const nextPos = { ...ensurePositions(prev) };
      delete nextPos[key];
      return {
        ...prev,
        nodes: prev.nodes.filter((n) => n.key !== key),
        edges: prev.edges.filter((e) => e.from !== key && e.to !== key),
        ui: {
          positions: nextPos,
          ...(prev.ui?.viewport !== undefined ? { viewport: prev.ui.viewport } : {}),
        },
      };
    });
    if (selectedNodeKey === key) setSelectedNodeKey(null);
    setSelectedEdgeIdx(null);
  };

  const updateSelectedNode = (patch: Partial<DagNode>) => {
    if (!selectedNodeKey) return;
    updateDag((prev) => ({
      ...prev,
      nodes: prev.nodes.map((n) => (n.key === selectedNodeKey ? { ...n, ...patch } : n)),
    }));
  };

  const renameSelectedNode = (newKeyRaw: string) => {
    if (!selectedNodeKey) return;
    const oldKey = selectedNodeKey;
    const newKey = newKeyRaw;
    updateDag((prev) => {
      const posMap = { ...ensurePositions(prev) };
      if (posMap[oldKey] && newKey !== oldKey) {
        posMap[newKey] = posMap[oldKey];
        delete posMap[oldKey];
      }
      return {
        ...prev,
        nodes: prev.nodes.map((n) => (n.key === oldKey ? { ...n, key: newKey } : n)),
        edges: prev.edges.map((e) => ({
          ...e,
          from: e.from === oldKey ? newKey : e.from,
          to: e.to === oldKey ? newKey : e.to,
        })),
        ui: {
          positions: posMap,
          ...(prev.ui?.viewport !== undefined ? { viewport: prev.ui.viewport } : {}),
        },
      };
    });
    setSelectedNodeKey(newKey);
  };

  const updateSelectedEdge = (patch: Partial<DagEdge>) => {
    if (selectedEdgeIdx === null) return;
    updateDag((prev) => ({
      ...prev,
      edges: prev.edges.map((e, i) => (i === selectedEdgeIdx ? { ...e, ...patch } : e)),
    }));
  };

  const deleteSelectedEdge = () => {
    if (selectedEdgeIdx === null) return;
    updateDag((prev) => ({
      ...prev,
      edges: prev.edges.filter((_, i) => i !== selectedEdgeIdx),
    }));
    setSelectedEdgeIdx(null);
  };

  const switchMode = (nextMode: 'canvas' | 'json') => {
    if (nextMode === editorMode) return;
    if (nextMode === 'json') {
      const normalized = normalizeDagForSave(dag);
      setJsonText(JSON.stringify(normalized, null, 2));
      setJsonError(null);
      setEditorMode('json');
      return;
    }
    try {
      const parsed = JSON.parse(jsonText) as DagDefinition;
      if (!parsed || typeof parsed !== 'object' || !Array.isArray(parsed.nodes)) {
        setJsonError('JSON must be an object with a "nodes" array.');
        return;
      }
      const nextDag: DagDefinition = {
        schema_version: parsed.schema_version || 1,
        nodes: parsed.nodes,
        edges: Array.isArray(parsed.edges) ? parsed.edges : [],
        ui: { positions: ensurePositions(parsed) },
      };
      setDag(nextDag);
      setJsonError(null);
      setEditorMode('canvas');
    } catch (err) {
      setJsonError(`Invalid JSON: ${(err as Error).message}`);
    }
  };

  const handleSvgPointerDown = (ev: ReactPointerEvent<SVGSVGElement>) => {
    if (ev.target === svgRef.current || (ev.target as Element).getAttribute('data-bg') === '1') {
      setSelectedNodeKey(null);
      setSelectedEdgeIdx(null);
      setDrag({
        kind: 'pan',
        startX: ev.clientX,
        startY: ev.clientY,
        origPanX: pan.x,
        origPanY: pan.y,
      });
    }
  };

  const handleSvgPointerMove = (ev: ReactPointerEvent<SVGSVGElement>) => {
    if (!drag) return;
    if (drag.kind === 'pan') {
      setPan({
        x: drag.origPanX + (ev.clientX - drag.startX),
        y: drag.origPanY + (ev.clientY - drag.startY),
      });
      return;
    }
    if (drag.kind === 'node') {
      const dx = (ev.clientX - drag.startX) / zoom;
      const dy = (ev.clientY - drag.startY) / zoom;
      const nextX = Math.round(drag.origX + dx);
      const nextY = Math.round(drag.origY + dy);
      updateDag((prev) => ({
        ...prev,
        ui: {
          positions: {
            ...ensurePositions(prev),
            [drag.nodeKey]: { x: nextX, y: nextY },
          },
          ...(prev.ui?.viewport !== undefined ? { viewport: prev.ui.viewport } : {}),
        },
      }));
      return;
    }
    if (drag.kind === 'connect') {
      const pt = toCanvasCoords(ev.clientX, ev.clientY);
      setDrag({ kind: 'connect', fromKey: drag.fromKey, cursorX: pt.x, cursorY: pt.y });
    }
  };

  const handleSvgPointerUp = (ev: ReactPointerEvent<SVGSVGElement>) => {
    if (drag?.kind === 'connect') {
      const el = document.elementFromPoint(ev.clientX, ev.clientY);
      const targetNodeKey = el?.closest('[data-node-key]')?.getAttribute('data-node-key');
      if (targetNodeKey && targetNodeKey !== drag.fromKey) {
        addEdge(drag.fromKey, targetNodeKey);
      }
    }
    setDrag(null);
  };

  const handleSave = async () => {
    setSubmitError(null);
    let candidate = dag;
    if (editorMode === 'json') {
      try {
        const parsed = JSON.parse(jsonText) as DagDefinition;
        if (!parsed || !Array.isArray(parsed.nodes)) {
          setJsonError('JSON must contain a "nodes" array.');
          return;
        }
        candidate = parsed;
      } catch (err) {
        setJsonError(`Invalid JSON: ${(err as Error).message}`);
        return;
      }
    }

    const trimmedName = name.trim();
    if (!detail && !trimmedName) {
      setSubmitError('Workflow name is required.');
      return;
    }
    if (scheduleKind === 'cron' && !cronExpr.trim()) {
      setSubmitError('Cron expression is required when schedule is set to cron.');
      return;
    }
    if (scheduleKind === 'once' && !runAt) {
      setSubmitError('Run-at timestamp is required when schedule is set to once.');
      return;
    }

    const normalized = normalizeDagForSave(candidate);
    const errors = validateDagClient(normalized);
    if (errors.length > 0) {
      setSubmitError(errors[0]);
      return;
    }

    const payload: WorkflowPayload = {
      ...(detail ? {} : { namespace, name: trimmedName }),
      description: description.trim(),
      enabled,
      schedule_kind: scheduleKind,
      cron_expr: scheduleKind === 'cron' ? cronExpr.trim() : null,
      timezone: timezone.trim() || 'UTC',
      run_at: scheduleKind === 'once' ? fromDatetimeLocalValue(runAt) : null,
      misfire_policy: detail?.workflow.misfire_policy ?? 'fire_once',
      misfire_grace_ms: detail?.workflow.misfire_grace_ms ?? 60_000,
      max_misfire_catchup: detail?.workflow.max_misfire_catchup ?? 100,
      concurrency_policy: concurrencyPolicy,
      dag: normalized,
    };

    setSaving(true);
    try {
      await onSave(payload, detail?.workflow.id ?? null);
      onClose();
    } catch (err) {
      setSubmitError((err as Error).message);
    } finally {
      setSaving(false);
    }
  };

  const renderExecutorFields = (node: DagNode) => {
    const cfg = node.executor_config ?? {};
    const setCfg = (key: string, val: unknown) => {
      updateSelectedNode({ executor_config: { ...cfg, [key]: val } });
    };

    if (rawCfgMode) {
      return (
        <label className="field">
          <span>Executor Config (JSON)</span>
          <textarea
            className="mono"
            rows={5}
            defaultValue={JSON.stringify(cfg, null, 2)}
            key={`${node.key}-rawcfg`}
            onBlur={(ev) => {
              try {
                const parsed = JSON.parse(ev.target.value);
                if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
                  updateSelectedNode({ executor_config: parsed as Record<string, unknown> });
                }
              } catch {
                setSubmitError(`Invalid executor_config JSON on node "${node.key}".`);
              }
            }}
          />
        </label>
      );
    }

    switch (node.executor_type) {
      case 'shell':
        return (
          <>
            <label className="field">
              <span>Command</span>
              <textarea
                className="mono"
                rows={3}
                value={String(cfg.command ?? '')}
                onChange={(ev) => setCfg('command', ev.target.value)}
                placeholder='echo "hello"'
              />
              <span className="hint-text">
                Print <code className="mono">::schedar:output::&#123;...&#125;</code> to pass
                structured JSON to downstream nodes.
              </span>
            </label>
            <label className="field">
              <span>Shell (optional)</span>
              <input
                className="mono"
                value={String(cfg.shell ?? '')}
                onChange={(ev) => setCfg('shell', ev.target.value || undefined)}
                placeholder="/bin/sh"
              />
            </label>
          </>
        );
      case 'http':
        return (
          <>
            <label className="field">
              <span>Method</span>
              <select
                value={String(cfg.method ?? 'GET')}
                onChange={(ev) => setCfg('method', ev.target.value)}
              >
                <option value="GET">GET</option>
                <option value="POST">POST</option>
                <option value="PUT">PUT</option>
                <option value="PATCH">PATCH</option>
                <option value="DELETE">DELETE</option>
              </select>
            </label>
            <label className="field">
              <span>URL</span>
              <input
                className="mono"
                value={String(cfg.url ?? '')}
                onChange={(ev) => setCfg('url', ev.target.value)}
                placeholder="https://example.com/hook"
              />
            </label>
          </>
        );
      case 'grpc':
        return (
          <>
            <label className="field">
              <span>Endpoint</span>
              <input
                className="mono"
                value={String(cfg.endpoint ?? '')}
                onChange={(ev) => setCfg('endpoint', ev.target.value)}
                placeholder="http://127.0.0.1:50051"
              />
            </label>
            <label className="field">
              <span>Service</span>
              <input
                className="mono"
                value={String(cfg.service ?? '')}
                onChange={(ev) => setCfg('service', ev.target.value)}
              />
            </label>
            <label className="field">
              <span>Method</span>
              <input
                className="mono"
                value={String(cfg.method ?? '')}
                onChange={(ev) => setCfg('method', ev.target.value)}
              />
            </label>
          </>
        );
      case 'docker':
        return (
          <>
            <label className="field">
              <span>Image</span>
              <input
                className="mono"
                value={String(cfg.image ?? '')}
                onChange={(ev) => setCfg('image', ev.target.value)}
                placeholder="alpine:3.20"
              />
            </label>
            <label className="field">
              <span>Command</span>
              <input
                className="mono"
                value={formatCommandList(cfg.command)}
                onChange={(ev) => setCfg('command', parseCommandList(ev.target.value))}
                placeholder="echo hello"
              />
            </label>
          </>
        );
      case 'k8s_job':
        return (
          <>
            <label className="field">
              <span>Namespace</span>
              <input
                className="mono"
                value={String(cfg.namespace ?? 'default')}
                onChange={(ev) => setCfg('namespace', ev.target.value)}
              />
            </label>
            <label className="field">
              <span>Image</span>
              <input
                className="mono"
                value={String(cfg.image ?? '')}
                onChange={(ev) => setCfg('image', ev.target.value)}
              />
            </label>
            <label className="field">
              <span>Command</span>
              <input
                className="mono"
                value={formatCommandList(cfg.command)}
                onChange={(ev) => setCfg('command', parseCommandList(ev.target.value))}
              />
            </label>
          </>
        );
      case 'sdk':
        return (
          <label className="field">
            <span>SDK Handler Name</span>
            <input
              className="mono"
              value={String(cfg.handler ?? '')}
              onChange={(ev) => setCfg('handler', ev.target.value)}
              placeholder="process_order"
            />
          </label>
        );
    }
  };

  return (
    <div className="modal-backdrop" role="dialog" aria-modal="true" aria-label="Workflow DAG Editor">
      <div className="modal dag-modal">
        <div className="dag-topbar">
          <div className="dag-meta-row">
            <input
              className="dag-name-input"
              placeholder="Workflow name"
              value={name}
              disabled={detail !== null}
              onChange={(ev) => setName(ev.target.value)}
            />
            <input
              className="dag-desc-input"
              placeholder="Description (optional)"
              value={description}
              onChange={(ev) => setDescription(ev.target.value)}
            />
            <select
              className="select-compact"
              value={scheduleKind}
              aria-label="Schedule kind"
              onChange={(ev) => setScheduleKind(ev.target.value as ScheduleKind)}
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
                onChange={(ev) => setCronExpr(ev.target.value)}
              />
            ) : null}
            {scheduleKind === 'once' ? (
              <input
                type="datetime-local"
                className="mono dag-cron-input"
                value={runAt}
                onChange={(ev) => setRunAt(ev.target.value)}
              />
            ) : null}
            {scheduleKind !== 'none' ? (
              <input
                className="mono dag-tz-input"
                placeholder="UTC"
                value={timezone}
                onChange={(ev) => setTimezone(ev.target.value)}
                title="Timezone"
              />
            ) : null}
            <select
              className="select-compact"
              value={concurrencyPolicy}
              aria-label="Concurrency policy"
              onChange={(ev) => setConcurrencyPolicy(ev.target.value as ConcurrencyPolicy)}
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
                onChange={(ev) => setEnabled(ev.target.checked)}
              />
              <span>Enabled</span>
            </label>
          </div>

          <div className="dag-actions-row">
            <div className="segmented">
              <button
                type="button"
                className={editorMode === 'canvas' ? 'active' : ''}
                onClick={() => switchMode('canvas')}
              >
                Canvas
              </button>
              <button
                type="button"
                className={editorMode === 'json' ? 'active' : ''}
                onClick={() => switchMode('json')}
              >
                JSON
              </button>
            </div>
            {editorMode === 'canvas' ? (
              <button type="button" className="btn btn-sm" onClick={handleAutoLayout}>
                <IconLayout size={13} />
                Auto Layout
              </button>
            ) : null}
            <button
              type="button"
              className="btn btn-primary btn-sm"
              disabled={saving}
              onClick={() => void handleSave()}
            >
              {saving ? 'Saving…' : detail ? 'Save Version' : 'Create Workflow'}
            </button>
            <button type="button" className="icon-btn" aria-label="Close" onClick={onClose}>
              <IconClose size={15} />
            </button>
          </div>
        </div>

        {submitError || jsonError || validationErrors.length > 0 ? (
          <div className="dag-validation-banner" role="alert">
            {submitError || jsonError || validationErrors.join(' · ')}
          </div>
        ) : null}

        {editorMode === 'canvas' ? (
          <div className="dag-workspace">
            <aside className="dag-palette">
              <div className="dag-section-label">Add Node</div>
              {EXECUTOR_TYPES.map((et) => (
                <button
                  key={et}
                  type="button"
                  className="dag-palette-btn"
                  onClick={() => addNode(et, 'normal')}
                >
                  <IconPlus size={12} />
                  <span>{EXECUTOR_LABELS[et]}</span>
                </button>
              ))}
              <button
                type="button"
                className="dag-palette-btn accent"
                onClick={() => addNode('shell', 'dynamic_map')}
              >
                <IconPlus size={12} />
                <span>Dynamic Map</span>
              </button>

              <div className="dag-section-label" style={{ marginTop: 14 }}>
                Templates
              </div>
              <button
                type="button"
                className="dag-palette-btn"
                onClick={() => loadTemplate('mapreduce')}
              >
                Dynamic MapReduce
              </button>
              <button
                type="button"
                className="dag-palette-btn"
                onClick={() => loadTemplate('linear')}
              >
                Linear 2-Step
              </button>
            </aside>

            <div className="dag-canvas-wrap">
              <svg
                ref={svgRef}
                className="dag-svg"
                onPointerDown={handleSvgPointerDown}
                onPointerMove={handleSvgPointerMove}
                onPointerUp={handleSvgPointerUp}
                onPointerLeave={handleSvgPointerUp}
              >
                <defs>
                  <pattern id="dag-grid" width="22" height="22" patternUnits="userSpaceOnUse">
                    <circle cx="1.5" cy="1.5" r="1" fill="var(--line)" />
                  </pattern>
                  <marker
                    id="dag-arrow"
                    viewBox="0 0 10 10"
                    refX="9"
                    refY="5"
                    markerWidth="7"
                    markerHeight="7"
                    orient="auto-start-reverse"
                  >
                    <path d="M 0 1.5 L 10 5 L 0 8.5 z" fill="var(--line-strong)" />
                  </marker>
                  <marker
                    id="dag-arrow-accent"
                    viewBox="0 0 10 10"
                    refX="9"
                    refY="5"
                    markerWidth="7"
                    markerHeight="7"
                    orient="auto-start-reverse"
                  >
                    <path d="M 0 1.5 L 10 5 L 0 8.5 z" fill="var(--accent)" />
                  </marker>
                </defs>
                <rect width="100%" height="100%" fill="url(#dag-grid)" data-bg="1" />

                <g transform={`translate(${pan.x}, ${pan.y}) scale(${zoom})`}>
                  {dag.edges.map((edge, idx) => {
                    const fromPos = positions[edge.from];
                    const toPos = positions[edge.to];
                    if (!fromPos || !toPos) return null;
                    const { path, midX, midY } = computeBezierEdgePath(fromPos, toPos);
                    const isSelected = selectedEdgeIdx === idx;
                    const badge =
                      edge.expr?.trim() ||
                      (edge.condition !== 'on_success' ? edge.condition : '');
                    return (
                      <g
                        key={`${edge.from}->${edge.to}-${idx}`}
                        className="dag-edge-group"
                        onClick={(ev) => {
                          ev.stopPropagation();
                          setSelectedEdgeIdx(idx);
                          setSelectedNodeKey(null);
                        }}
                      >
                        <path d={path} fill="none" stroke="transparent" strokeWidth={14} />
                        <path
                          d={path}
                          fill="none"
                          stroke={edgeColor(edge.condition, isSelected)}
                          strokeWidth={isSelected ? 2.4 : 1.75}
                          markerEnd={isSelected ? 'url(#dag-arrow-accent)' : 'url(#dag-arrow)'}
                        />
                        {badge ? (
                          <g transform={`translate(${midX}, ${midY})`}>
                            <rect
                              x={-38}
                              y={-10}
                              width={76}
                              height={20}
                              rx={10}
                              fill="var(--bg-2)"
                              stroke={edgeColor(edge.condition, isSelected)}
                              strokeWidth={1}
                            />
                            <text
                              textAnchor="middle"
                              dominantBaseline="middle"
                              className="dag-edge-label"
                            >
                              {truncateText(badge, 12)}
                            </text>
                          </g>
                        ) : null}
                      </g>
                    );
                  })}

                  {drag?.kind === 'connect' && positions[drag.fromKey] ? (
                    <path
                      d={
                        computeBezierEdgePath(positions[drag.fromKey], {
                          x: drag.cursorX,
                          y: drag.cursorY - NODE_HEIGHT / 2,
                        }).path
                      }
                      fill="none"
                      stroke="var(--accent)"
                      strokeWidth={2}
                      strokeDasharray="6 4"
                      pointerEvents="none"
                    />
                  ) : null}

                  {dag.nodes.map((node) => {
                    const pos = positions[node.key] ?? { x: 40, y: 40 };
                    const isSelected = selectedNodeKey === node.key;
                    const isMap = node.mode === 'dynamic_map';
                    return (
                      <g
                        key={node.key}
                        data-node-key={node.key}
                        transform={`translate(${pos.x}, ${pos.y})`}
                        className={`dag-node${isSelected ? ' selected' : ''}${isMap ? ' is-map' : ''}`}
                        onPointerDown={(ev) => {
                          if ((ev.target as Element).getAttribute('data-port')) return;
                          ev.stopPropagation();
                          setSelectedNodeKey(node.key);
                          setSelectedEdgeIdx(null);
                          setDrag({
                            kind: 'node',
                            nodeKey: node.key,
                            startX: ev.clientX,
                            startY: ev.clientY,
                            origX: pos.x,
                            origY: pos.y,
                          });
                        }}
                      >
                        <rect
                          width={NODE_WIDTH}
                          height={NODE_HEIGHT}
                          rx={10}
                          className="dag-node-rect"
                        />
                        <text x={14} y={24} className="dag-node-title">
                          {truncateText(node.label || node.key, 20)}
                        </text>
                        <text x={14} y={42} className="dag-node-key">
                          {truncateText(node.key, 24)}
                        </text>
                        <g transform={`translate(14, ${NODE_HEIGHT - 22})`}>
                          <rect width={54} height={16} rx={4} className="dag-chip-bg" />
                          <text x={27} y={11} textAnchor="middle" className="dag-chip-text">
                            {EXECUTOR_LABELS[node.executor_type]}
                          </text>
                        </g>
                        {node.mode !== 'normal' ? (
                          <g transform={`translate(74, ${NODE_HEIGHT - 22})`}>
                            <rect
                              width={node.mode === 'dynamic_map' ? 92 : 64}
                              height={16}
                              rx={4}
                              className={isMap ? 'dag-chip-map-bg' : 'dag-chip-bg'}
                            />
                            <text
                              x={node.mode === 'dynamic_map' ? 46 : 32}
                              y={11}
                              textAnchor="middle"
                              className={isMap ? 'dag-chip-map-text' : 'dag-chip-text'}
                            >
                              {node.mode === 'dynamic_map'
                                ? `map ×${node.map_config?.max_concurrency ?? 10}`
                                : node.mode}
                            </text>
                          </g>
                        ) : null}

                        {/* Input port */}
                        <circle
                          cx={0}
                          cy={NODE_HEIGHT / 2}
                          r={6}
                          data-port="in"
                          data-node-key={node.key}
                          className="dag-port"
                        />
                        {/* Output port */}
                        <circle
                          cx={NODE_WIDTH}
                          cy={NODE_HEIGHT / 2}
                          r={6}
                          data-port="out"
                          className="dag-port dag-port-out"
                          onPointerDown={(ev) => {
                            ev.stopPropagation();
                            const pt = toCanvasCoords(ev.clientX, ev.clientY);
                            setDrag({
                              kind: 'connect',
                              fromKey: node.key,
                              cursorX: pt.x,
                              cursorY: pt.y,
                            });
                          }}
                        />
                      </g>
                    );
                  })}
                </g>
              </svg>

              <div className="dag-zoom-controls">
                <button
                  type="button"
                  className="btn btn-sm"
                  onClick={() => setZoom((z) => Math.max(0.4, Number((z - 0.1).toFixed(2))))}
                >
                  −
                </button>
                <span className="mono">{Math.round(zoom * 100)}%</span>
                <button
                  type="button"
                  className="btn btn-sm"
                  onClick={() => setZoom((z) => Math.min(2, Number((z + 0.1).toFixed(2))))}
                >
                  +
                </button>
                <button
                  type="button"
                  className="btn btn-sm"
                  onClick={() => {
                    setPan({ x: 24, y: 24 });
                    setZoom(1);
                  }}
                >
                  Reset
                </button>
              </div>
            </div>

            <aside className="dag-inspector">
              {selectedNode ? (
                <div className="dag-inspector-body">
                  <div className="dag-inspector-head">
                    <span>Node Inspector</span>
                    <button
                      type="button"
                      className="btn btn-sm btn-danger"
                      onClick={() => deleteNode(selectedNode.key)}
                    >
                      <IconTrash size={12} />
                      Delete
                    </button>
                  </div>

                  <label className="field">
                    <span>Node Key</span>
                    <input
                      className="mono"
                      value={selectedNode.key}
                      onChange={(ev) => renameSelectedNode(ev.target.value)}
                    />
                  </label>
                  <label className="field">
                    <span>Label</span>
                    <input
                      value={selectedNode.label ?? ''}
                      onChange={(ev) => updateSelectedNode({ label: ev.target.value })}
                    />
                  </label>

                  <div className="field-row">
                    <label className="field">
                      <span>Executor</span>
                      <select
                        value={selectedNode.executor_type}
                        onChange={(ev) => {
                          const nextExec = ev.target.value as ExecutorType;
                          updateSelectedNode({
                            executor_type: nextExec,
                            executor_config: defaultExecutorConfig(nextExec),
                          });
                        }}
                      >
                        {EXECUTOR_TYPES.map((et) => (
                          <option key={et} value={et}>
                            {EXECUTOR_LABELS[et]}
                          </option>
                        ))}
                      </select>
                    </label>
                    <label className="field">
                      <span>Mode</span>
                      <select
                        value={selectedNode.mode}
                        onChange={(ev) => {
                          const nextMode = ev.target.value as DagNodeMode;
                          updateSelectedNode({
                            mode: nextMode,
                            map_config:
                              nextMode === 'dynamic_map'
                                ? selectedNode.map_config ?? {
                                    map_from: upstreamNodeKeys[0]
                                      ? `nodes.${upstreamNodeKeys[0]}.output.items`
                                      : 'params.items',
                                    max_concurrency: 10,
                                    max_items: 1000,
                                    empty_policy: 'skip',
                                  }
                                : null,
                          });
                        }}
                      >
                        <option value="normal">Normal</option>
                        <option value="shard">Shard</option>
                        <option value="broadcast">Broadcast</option>
                        <option value="dynamic_map">Dynamic Map</option>
                      </select>
                    </label>
                  </div>

                  {selectedNode.mode === 'shard' ? (
                    <label className="field">
                      <span>Shard Total</span>
                      <input
                        type="number"
                        min={1}
                        value={selectedNode.shard_total}
                        onChange={(ev) =>
                          updateSelectedNode({ shard_total: Math.max(1, Number(ev.target.value) || 1) })
                        }
                      />
                    </label>
                  ) : null}

                  {selectedNode.mode === 'dynamic_map' ? (
                    <div className="dag-map-card">
                      <div className="dag-section-label">Dynamic Map (ForEach)</div>
                      <label className="field">
                        <span>Source Array Path</span>
                        <input
                          className="mono"
                          value={selectedNode.map_config?.map_from ?? ''}
                          onChange={(ev) =>
                            updateSelectedNode({
                              map_config: {
                                map_from: ev.target.value,
                                max_concurrency: selectedNode.map_config?.max_concurrency ?? 10,
                                max_items: selectedNode.map_config?.max_items ?? 1000,
                                empty_policy: selectedNode.map_config?.empty_policy ?? 'skip',
                              },
                            })
                          }
                          placeholder="nodes.list_items.output.items"
                        />
                      </label>
                      {upstreamNodeKeys.length > 0 ? (
                        <div className="dag-quick-paths">
                          {upstreamNodeKeys.map((uk) => {
                            const suggested = `nodes.${uk}.output.items`;
                            return (
                              <button
                                key={uk}
                                type="button"
                                className="dag-chip-btn mono"
                                onClick={() =>
                                  updateSelectedNode({
                                    map_config: {
                                      map_from: suggested,
                                      max_concurrency:
                                        selectedNode.map_config?.max_concurrency ?? 10,
                                      max_items: selectedNode.map_config?.max_items ?? 1000,
                                      empty_policy: selectedNode.map_config?.empty_policy ?? 'skip',
                                    },
                                  })
                                }
                              >
                                {suggested}
                              </button>
                            );
                          })}
                        </div>
                      ) : null}
                      <div className="field-row">
                        <label className="field">
                          <span>Concurrency</span>
                          <input
                            type="number"
                            min={1}
                            max={1000}
                            value={selectedNode.map_config?.max_concurrency ?? 10}
                            onChange={(ev) =>
                              updateSelectedNode({
                                map_config: {
                                  map_from: selectedNode.map_config?.map_from ?? '',
                                  max_concurrency: Number(ev.target.value) || 1,
                                  max_items: selectedNode.map_config?.max_items ?? 1000,
                                  empty_policy: selectedNode.map_config?.empty_policy ?? 'skip',
                                },
                              })
                            }
                          />
                        </label>
                        <label className="field">
                          <span>Max Items</span>
                          <input
                            type="number"
                            min={1}
                            max={1000}
                            value={selectedNode.map_config?.max_items ?? 1000}
                            onChange={(ev) =>
                              updateSelectedNode({
                                map_config: {
                                  map_from: selectedNode.map_config?.map_from ?? '',
                                  max_concurrency: selectedNode.map_config?.max_concurrency ?? 10,
                                  max_items: Number(ev.target.value) || 100,
                                  empty_policy: selectedNode.map_config?.empty_policy ?? 'skip',
                                },
                              })
                            }
                          />
                        </label>
                      </div>
                      <label className="field">
                        <span>When Empty</span>
                        <select
                          value={selectedNode.map_config?.empty_policy ?? 'skip'}
                          onChange={(ev) =>
                            updateSelectedNode({
                              map_config: {
                                map_from: selectedNode.map_config?.map_from ?? '',
                                max_concurrency: selectedNode.map_config?.max_concurrency ?? 10,
                                max_items: selectedNode.map_config?.max_items ?? 1000,
                                empty_policy: ev.target.value as DynamicMapEmptyPolicy,
                              },
                            })
                          }
                        >
                          <option value="skip">Skip node</option>
                          <option value="fail">Fail execution</option>
                        </select>
                      </label>
                      <div className="hint-text">
                        Use <code className="mono">{'{{item}}'}</code> and{' '}
                        <code className="mono">{'{{item_index}}'}</code> inside this node, and{' '}
                        <code className="mono">{`{{nodes.${selectedNode.key}.outputs}}`}</code>{' '}
                        downstream.
                      </div>
                    </div>
                  ) : null}

                  <div className="dag-inspector-subhead">
                    <span>Executor Config</span>
                    <button
                      type="button"
                      className="link-btn"
                      onClick={() => setRawCfgMode((v) => !v)}
                    >
                      {rawCfgMode ? 'Form' : 'Raw JSON'}
                    </button>
                  </div>
                  {renderExecutorFields(selectedNode)}

                  <div className="field-row">
                    <label className="field">
                      <span>Target Group</span>
                      <input
                        className="mono"
                        value={selectedNode.target_group}
                        onChange={(ev) => updateSelectedNode({ target_group: ev.target.value })}
                      />
                    </label>
                    <label className="field">
                      <span>Max Attempts</span>
                      <input
                        type="number"
                        min={1}
                        value={selectedNode.max_attempts}
                        onChange={(ev) =>
                          updateSelectedNode({
                            max_attempts: Math.max(1, Number(ev.target.value) || 1),
                          })
                        }
                      />
                    </label>
                  </div>

                  <label className="field">
                    <span>Timeout (ms)</span>
                    <input
                      type="number"
                      min={1000}
                      step={1000}
                      value={selectedNode.timeout_ms}
                      onChange={(ev) =>
                        updateSelectedNode({
                          timeout_ms: Math.max(1000, Number(ev.target.value) || 300_000),
                        })
                      }
                    />
                  </label>
                  <label className="field">
                    <span>Target Tags (comma-separated)</span>
                    <input
                      className="mono"
                      value={selectedNode.target_tags.join(', ')}
                      onChange={(ev) =>
                        updateSelectedNode({
                          target_tags: ev.target.value
                            .split(',')
                            .map((s) => s.trim())
                            .filter(Boolean),
                        })
                      }
                    />
                  </label>
                  <label className="field">
                    <span>Secret Refs (comma-separated)</span>
                    <input
                      className="mono"
                      value={selectedNode.secret_refs.join(', ')}
                      onChange={(ev) =>
                        updateSelectedNode({
                          secret_refs: ev.target.value
                            .split(',')
                            .map((s) => s.trim())
                            .filter(Boolean),
                        })
                      }
                    />
                  </label>

                  {availableConnectTargets.length > 0 ? (
                    <div className="field">
                      <span>Connect To</span>
                      <div className="inline-row">
                        <select
                          value={connectTargetKey}
                          onChange={(ev) => setConnectTargetKey(ev.target.value)}
                        >
                          <option value="">Select node…</option>
                          {availableConnectTargets.map((t) => (
                            <option key={t.key} value={t.key}>
                              {t.label || t.key} ({t.key})
                            </option>
                          ))}
                        </select>
                        <button
                          type="button"
                          className="btn btn-sm"
                          disabled={!connectTargetKey}
                          onClick={() => {
                            if (connectTargetKey) {
                              addEdge(selectedNode.key, connectTargetKey);
                              setConnectTargetKey('');
                            }
                          }}
                        >
                          Add Edge
                        </button>
                      </div>
                    </div>
                  ) : null}
                </div>
              ) : selectedEdge ? (
                <div className="dag-inspector-body">
                  <div className="dag-inspector-head">
                    <span>Edge Inspector</span>
                    <button
                      type="button"
                      className="btn btn-sm btn-danger"
                      onClick={deleteSelectedEdge}
                    >
                      <IconTrash size={12} />
                      Delete
                    </button>
                  </div>
                  <div className="dag-edge-summary mono">
                    {selectedEdge.from} → {selectedEdge.to}
                  </div>
                  <label className="field">
                    <span>Condition</span>
                    <select
                      value={selectedEdge.condition}
                      onChange={(ev) =>
                        updateSelectedEdge({ condition: ev.target.value as DagEdgeCondition })
                      }
                    >
                      <option value="on_success">On Success</option>
                      <option value="on_failure">On Failure</option>
                      <option value="always">Always</option>
                    </select>
                  </label>
                  <label className="field">
                    <span>Expression (optional)</span>
                    <input
                      className="mono"
                      value={selectedEdge.expr ?? ''}
                      onChange={(ev) => updateSelectedEdge({ expr: ev.target.value || null })}
                      placeholder='nodes.step1.output.status == "ok"'
                    />
                  </label>
                </div>
              ) : (
                <div className="dag-inspector-empty">
                  <div className="dag-section-label">Canvas Controls</div>
                  <p>Drag nodes to reposition. Pan by dragging empty canvas space.</p>
                  <p>
                    Drag from a node&apos;s right port to another node&apos;s left port to create a
                    dependency edge.
                  </p>
                  <p>Click any node or edge to inspect and edit its configuration.</p>
                </div>
              )}
            </aside>
          </div>
        ) : (
          <div className="dag-json-wrap">
            <div className="dag-json-toolbar">
              <span className="muted">Direct edit for `DagDefinition` JSON schema v1.</span>
              <button
                type="button"
                className="btn btn-sm"
                onClick={() => {
                  try {
                    setJsonText(JSON.stringify(JSON.parse(jsonText), null, 2));
                    setJsonError(null);
                  } catch (err) {
                    setJsonError(`Invalid JSON: ${(err as Error).message}`);
                  }
                }}
              >
                Format JSON
              </button>
            </div>
            <textarea
              className="mono dag-json-textarea"
              value={jsonText}
              onChange={(ev) => {
                setJsonText(ev.target.value);
                setJsonError(null);
              }}
            />
          </div>
        )}
      </div>
    </div>
  );
}
