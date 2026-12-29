import { type PointerEvent as ReactPointerEvent, useEffect, useMemo, useRef, useState } from 'react';
import type {
  ConcurrencyPolicy,
  DagDefinition,
  DagEdge,
  DagNode,
  DagNodeMode,
  ExecutorType,
  ScheduleKind,
  WorkflowPayload,
} from '../types/api';
import {
  autoLayoutDag,
  createDefaultNode,
  createLinearStarterDag,
  createStarterMapReduceDag,
  ensurePositions,
  normalizeDagForSave,
  validateDagClient,
} from '../utils/dag';
import { fromDatetimeLocalValue, toDatetimeLocalValue } from '../utils/format';
import { DagCanvas } from './dag-editor/DagCanvas';
import { DagHeaderForm } from './dag-editor/DagHeaderForm';
import { DagInspector } from './dag-editor/DagInspector';
import type { DagEditorProps, DragState } from './dag-editor/types';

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
    setDag((prev) => updater(prev));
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

  const renameSelectedNode = (newKey: string) => {
    if (!selectedNodeKey) return;
    const oldKey = selectedNodeKey;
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

  return (
    <div className="modal-backdrop" role="dialog" aria-modal="true" aria-label="Workflow DAG Editor">
      <div className="modal dag-modal">
        <DagHeaderForm
          isEditing={detail !== null}
          name={name}
          description={description}
          enabled={enabled}
          scheduleKind={scheduleKind}
          cronExpr={cronExpr}
          timezone={timezone}
          runAt={runAt}
          concurrencyPolicy={concurrencyPolicy}
          editorMode={editorMode}
          saving={saving}
          onNameChange={setName}
          onDescriptionChange={setDescription}
          onEnabledChange={setEnabled}
          onScheduleKindChange={setScheduleKind}
          onCronExprChange={setCronExpr}
          onTimezoneChange={setTimezone}
          onRunAtChange={setRunAt}
          onConcurrencyPolicyChange={setConcurrencyPolicy}
          onSwitchMode={switchMode}
          onAutoLayout={handleAutoLayout}
          onSave={() => void handleSave()}
          onClose={onClose}
        />

        {submitError || jsonError || validationErrors.length > 0 ? (
          <div className="dag-validation-banner" role="alert">
            {submitError || jsonError || validationErrors.join(' · ')}
          </div>
        ) : null}

        {editorMode === 'canvas' ? (
          <div className="dag-workspace">
            <DagCanvas
              svgRef={svgRef}
              dag={dag}
              positions={positions}
              pan={pan}
              zoom={zoom}
              drag={drag}
              selectedNodeKey={selectedNodeKey}
              selectedEdgeIdx={selectedEdgeIdx}
              onAddNode={addNode}
              onLoadTemplate={loadTemplate}
              onSvgPointerDown={handleSvgPointerDown}
              onSvgPointerMove={handleSvgPointerMove}
              onSvgPointerUp={handleSvgPointerUp}
              onSelectNode={(key) => {
                setSelectedNodeKey(key);
                setSelectedEdgeIdx(null);
              }}
              onSelectEdge={(idx) => {
                setSelectedEdgeIdx(idx);
                setSelectedNodeKey(null);
              }}
              onStartNodeDrag={(nodeKey, startX, startY, origX, origY) => {
                setDrag({ kind: 'node', nodeKey, startX, startY, origX, origY });
              }}
              onStartConnect={(fromKey, clientX, clientY) => {
                const pt = toCanvasCoords(clientX, clientY);
                setDrag({ kind: 'connect', fromKey, cursorX: pt.x, cursorY: pt.y });
              }}
              onZoomChange={setZoom}
              onResetView={() => {
                setPan({ x: 24, y: 24 });
                setZoom(1);
              }}
            />

            <DagInspector
              selectedNode={selectedNode}
              selectedEdge={selectedEdge}
              upstreamNodeKeys={upstreamNodeKeys}
              availableConnectTargets={availableConnectTargets}
              rawCfgMode={rawCfgMode}
              connectTargetKey={connectTargetKey}
              onToggleRawCfgMode={() => setRawCfgMode((v) => !v)}
              onConnectTargetChange={setConnectTargetKey}
              onUpdateNode={updateSelectedNode}
              onRenameNode={renameSelectedNode}
              onDeleteNode={deleteNode}
              onAddEdge={addEdge}
              onUpdateEdge={updateSelectedEdge}
              onDeleteEdge={deleteSelectedEdge}
              onError={setSubmitError}
            />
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
