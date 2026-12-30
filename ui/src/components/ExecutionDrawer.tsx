import { type ReactNode, useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { api, openAttemptLogStream } from '../api/client';
import type {
  DagDefinition,
  ExecutionDetail,
  Job,
  LogChunk,
  LogStream,
  LogStreamFilter,
  SseStateMode,
  TaskInstance,
  ToastKind,
  Worker,
  Workflow,
} from '../types/api';
import { parseAnsiSegments, stripAnsi } from '../utils/ansi';
import {
  computeBezierEdgePath,
  computeCanvasBounds,
  ensurePositions,
  NODE_HEIGHT,
  NODE_WIDTH,
} from '../utils/dag';
import {
  ACTIVE_EXEC_STATUSES,
  formatBytes,
  formatDateTime,
  formatDuration,
  normStatus,
  shortId,
  TERMINAL_ATTEMPT_STATUSES,
} from '../utils/format';
import { IconClose, IconRefresh, IconSearch } from './Icons';
import { StatusBadge } from './StatusBadge';

const TERMINAL_EXEC_STATUSES = new Set(['succeeded', 'failed', 'timed_out', 'canceled', 'skipped']);

function rollupNodeStatus(tasks: TaskInstance[]): string {
  if (tasks.length === 0) return 'blocked';
  const statuses = tasks.map((t) => normStatus(t.status));
  if (statuses.some((s) => s === 'running' || s === 'dispatched')) return 'running';
  if (statuses.some((s) => s === 'retry_wait' || s === 'ready')) return 'ready';
  if (statuses.some((s) => s === 'failed' || s === 'timed_out')) return 'failed';
  if (statuses.some((s) => s === 'canceled')) return 'canceled';
  if (statuses.every((s) => s === 'succeeded')) return 'succeeded';
  if (statuses.every((s) => s === 'skipped')) return 'skipped';
  if (statuses.every((s) => s === 'succeeded' || s === 'skipped')) return 'succeeded';
  return statuses[0];
}

function truncateLabel(text: string, maxLen: number): string {
  return text.length > maxLen ? `${text.slice(0, maxLen - 1)}…` : text;
}

function renderHighlightedText(text: string, queryLower: string, isActiveLine: boolean) {
  if (!queryLower) return text;
  const lower = text.toLowerCase();
  const parts: Array<ReactNode> = [];
  let cursor = 0;
  let matchIdx = 0;
  while (cursor < text.length) {
    const found = lower.indexOf(queryLower, cursor);
    if (found === -1) {
      parts.push(text.slice(cursor));
      break;
    }
    if (found > cursor) parts.push(text.slice(cursor, found));
    const end = found + queryLower.length;
    parts.push(
      <mark
        key={`m-${matchIdx}`}
        className={`log-match${isActiveLine ? ' log-match-active' : ''}`}
      >
        {text.slice(found, end)}
      </mark>
    );
    matchIdx += 1;
    cursor = end;
  }
  return parts.length > 0 ? parts : text;
}

interface ExecutionDrawerProps {
  executionId: string | null;
  jobsById: Map<string, Job>;
  workflowsById: Map<string, Workflow>;
  workers: Worker[];
  onClose: () => void;
  onCancelExecution: (execId: string) => Promise<void>;
  onOpenExecution?: (execId: string) => void;
  onRefreshAll: () => void;
  toast: (message: string, kind?: ToastKind, durationMs?: number) => void;
}

const STREAM_FILTERS: { id: LogStreamFilter; label: string }[] = [
  { id: 'all', label: 'All' },
  { id: 'stdout', label: 'stdout' },
  { id: 'stderr', label: 'stderr' },
  { id: 'system', label: 'system' },
];

export function ExecutionDrawer({
  executionId,
  jobsById,
  workflowsById,
  workers,
  onClose,
  onCancelExecution,
  onOpenExecution,
  onRefreshAll,
  toast,
}: ExecutionDrawerProps) {
  const [detail, setDetail] = useState<ExecutionDetail | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [selectedTaskId, setSelectedTaskId] = useState<string | null>(null);
  const [selectedAttemptId, setSelectedAttemptId] = useState<string | null>(null);
  const [dagDef, setDagDef] = useState<DagDefinition | null>(null);
  const [selectedNodeFilter, setSelectedNodeFilter] = useState<string | null>(null);
  const [rerunning, setRerunning] = useState(false);
  const dagCacheRef = useRef<Map<string, DagDefinition>>(new Map());

  const [logLines, setLogLines] = useState<LogChunk[]>([]);
  const [logPlaceholder, setLogPlaceholder] = useState('Select an attempt to view logs.');
  const [streamFilter, setStreamFilter] = useState<LogStreamFilter>('all');
  const [logSearch, setLogSearch] = useState('');
  const [matchesOnly, setMatchesOnly] = useState(false);
  const [activeMatchIdx, setActiveMatchIdx] = useState(0);
  const [wrap, setWrap] = useState(true);
  const [follow, setFollow] = useState(true);
  const [sseMode, setSseMode] = useState<SseStateMode>('idle');
  const [sseText, setSseText] = useState('Idle');
  const [showJumpBottom, setShowJumpBottom] = useState(false);

  const seenSeqRef = useRef<Set<number>>(new Set());
  const logConsoleRef = useRef<HTMLDivElement | null>(null);
  const followRef = useRef(follow);
  followRef.current = follow;

  const fetchDetail = useCallback(async (id: string, quiet = false) => {
    try {
      const data = await api.getExecution(id);
      setDetail(data);
      setLoadError(null);
      setSelectedTaskId((prev) =>
        prev && data.tasks.some((t) => t.id === prev) ? prev : (data.tasks[0]?.id ?? null)
      );
    } catch (err) {
      if (!quiet) setLoadError((err as Error).message);
    }
  }, []);

  useEffect(() => {
    if (!executionId) {
      setDetail(null);
      setSelectedTaskId(null);
      setSelectedAttemptId(null);
      setLoadError(null);
      setLogLines([]);
      setLogPlaceholder('Select an attempt to view logs.');
      setSseMode('idle');
      setSseText('Idle');
      return;
    }

    setDetail(null);
    setSelectedTaskId(null);
    setSelectedAttemptId(null);
    setSelectedNodeFilter(null);
    setDagDef(null);
    setLoadError(null);
    setLogLines([]);
    setLogSearch('');
    setMatchesOnly(false);
    setActiveMatchIdx(0);
    setLogPlaceholder('Loading execution details…');
    void fetchDetail(executionId, false);
  }, [executionId, fetchDetail]);

  const execStatus = detail?.execution.status;
  const execIsActive = !execStatus || ACTIVE_EXEC_STATUSES.has(normStatus(execStatus));
  const wasActiveRef = useRef(false);

  useEffect(() => {
    if (!executionId) {
      wasActiveRef.current = false;
      return;
    }
    if (execIsActive) {
      wasActiveRef.current = true;
      const timer = window.setInterval(() => {
        void fetchDetail(executionId, true);
      }, 2000);
      return () => window.clearInterval(timer);
    }
    if (wasActiveRef.current) {
      wasActiveRef.current = false;
      onRefreshAll();
    }
  }, [executionId, execIsActive, fetchDetail, onRefreshAll]);

  const execTargetKind = detail?.execution.target_kind;
  const execTargetId = detail?.execution.target_id;
  useEffect(() => {
    if (execTargetKind !== 'workflow' || !execTargetId) {
      setDagDef(null);
      return;
    }
    const cached = dagCacheRef.current.get(execTargetId);
    if (cached) {
      setDagDef(cached);
      return;
    }
    let cancelled = false;
    void api
      .getWorkflow(execTargetId)
      .then((res) => {
        if (cancelled) return;
        const loaded = res.active_version?.dag_json;
        if (loaded && Array.isArray(loaded.nodes)) {
          dagCacheRef.current.set(execTargetId, loaded);
          setDagDef(loaded);
        }
      })
      .catch(() => {
        if (!cancelled) setDagDef(null);
      });
    return () => {
      cancelled = true;
    };
  }, [execTargetKind, execTargetId]);

  const taskAttempts = useMemo(() => {
    if (!detail || !selectedTaskId) return [];
    return detail.attempts
      .filter((a) => a.task_instance_id === selectedTaskId)
      .sort((a, b) => a.attempt_no - b.attempt_no);
  }, [detail, selectedTaskId]);

  useEffect(() => {
    if (taskAttempts.length === 0) {
      setSelectedAttemptId(null);
      return;
    }
    setSelectedAttemptId((prev) =>
      prev && taskAttempts.some((a) => a.id === prev)
        ? prev
        : taskAttempts[taskAttempts.length - 1].id
    );
  }, [taskAttempts]);

  const selectedAttempt = useMemo(
    () => taskAttempts.find((a) => a.id === selectedAttemptId) ?? null,
    [taskAttempts, selectedAttemptId]
  );

  const selectedAttemptIsTerminal = selectedAttempt
    ? TERMINAL_ATTEMPT_STATUSES.has(normStatus(selectedAttempt.status))
    : false;

  useEffect(() => {
    if (!executionId) return;
    if (!selectedAttemptId) {
      seenSeqRef.current = new Set();
      setLogLines([]);
      setShowJumpBottom(false);
      setSseMode('idle');
      setSseText('Idle');
      setLogPlaceholder(
        selectedTaskId
          ? 'No attempts recorded for this task instance.'
          : 'Select an attempt to view logs.'
      );
      return;
    }

    let cancelled = false;
    let source: EventSource | null = null;
    seenSeqRef.current = new Set();
    setLogLines([]);
    setShowJumpBottom(false);
    setLogPlaceholder('Loading logs…');
    setSseMode('connecting');
    setSseText('Loading');

    const appendChunks = (incoming: LogChunk[]) => {
      if (incoming.length === 0) return;
      const fresh: LogChunk[] = [];
      for (const chunk of incoming) {
        const seq = Number(chunk.seq);
        if (Number.isFinite(seq)) {
          if (seenSeqRef.current.has(seq)) continue;
          seenSeqRef.current.add(seq);
        }
        const stream: LogStream =
          chunk.stream === 'stderr' || chunk.stream === 'system' ? chunk.stream : 'stdout';
        fresh.push({
          seq: Number.isFinite(seq) ? seq : seenSeqRef.current.size,
          stream,
          ts: chunk.ts ?? null,
          text: String(chunk.text ?? ''),
        });
      }
      if (fresh.length > 0) {
        setLogLines((prev) => [...prev, ...fresh]);
      }
    };

    const start = async () => {
      let lastSeq = 0;
      let totalLoaded = 0;
      try {
        const PAGE_SIZE = 500;
        const MAX_PAGES = 4;
        for (let page = 0; page < MAX_PAGES; page += 1) {
          const res = await api.getAttemptLogs(selectedAttemptId, lastSeq, PAGE_SIZE);
          if (cancelled) return;
          const items = Array.isArray(res?.items) ? res.items : [];
          for (const item of items) {
            const seq = Number(item.seq);
            if (Number.isFinite(seq) && seq > lastSeq) lastSeq = seq;
          }
          totalLoaded += items.length;
          appendChunks(items);
          if (items.length < PAGE_SIZE) break;
        }
        if (totalLoaded === 0) {
          setLogPlaceholder(
            selectedAttemptIsTerminal
              ? 'No log output recorded for this attempt.'
              : 'Waiting for log output…'
          );
        }
      } catch (err) {
        if (cancelled) return;
        setLogPlaceholder(`Failed to fetch logs: ${(err as Error).message}`);
        setSseMode('error');
        setSseText('Error');
        return;
      }

      if (selectedAttemptIsTerminal) {
        setSseMode('idle');
        setSseText(`Done (${normStatus(selectedAttempt?.status)})`);
        return;
      }

      setSseMode('connecting');
      setSseText('Streaming…');
      source = openAttemptLogStream(selectedAttemptId, lastSeq);

      source.addEventListener('open', () => {
        if (cancelled) return;
        setSseMode('live');
        setSseText('Live');
      });

      source.addEventListener('log', (ev) => {
        if (cancelled) return;
        try {
          const payload = JSON.parse((ev as MessageEvent<string>).data) as LogChunk;
          appendChunks([payload]);
          setSseMode('live');
          setSseText('Live');
        } catch {
          // Ignore malformed SSE frame.
        }
      });

      source.addEventListener('done', (ev) => {
        if (cancelled) return;
        let status = 'done';
        try {
          const payload = JSON.parse((ev as MessageEvent<string>).data) as { status?: string };
          if (payload?.status) status = normStatus(payload.status);
        } catch {
          // Ignore malformed done frame.
        }
        source?.close();
        source = null;
        setSseMode('idle');
        setSseText(`Done (${status})`);
        void fetchDetail(executionId, true);
        onRefreshAll();
      });

      source.addEventListener('error', () => {
        if (cancelled) return;
        if (source?.readyState === EventSource.CLOSED) {
          setSseMode('idle');
          setSseText('Closed');
          source = null;
        } else {
          setSseMode('error');
          setSseText('Reconnecting…');
        }
      });
    };

    void start();

    return () => {
      cancelled = true;
      if (source) {
        source.close();
      }
    };
  }, [executionId, selectedTaskId, selectedAttemptId, selectedAttemptIsTerminal, selectedAttempt?.status, fetchDetail, onRefreshAll]);

  useEffect(() => {
    const el = logConsoleRef.current;
    if (!el) return;
    if (followRef.current) {
      el.scrollTop = el.scrollHeight;
      setShowJumpBottom(false);
    } else if (logLines.length > 0) {
      setShowJumpBottom(true);
    }
  }, [logLines, streamFilter]);

  if (!executionId) return null;

  const exec = detail?.execution;
  const isWorkflow = exec?.target_kind === 'workflow';
  const targetLabel = exec
    ? isWorkflow
      ? (workflowsById.get(exec.target_id)?.name ?? shortId(exec.target_id))
      : (jobsById.get(exec.target_id)?.name ?? shortId(exec.target_id))
    : 'Execution';
  const canCancel =
    exec && ACTIVE_EXEC_STATUSES.has(normStatus(exec.status)) && normStatus(exec.status) !== 'canceling';
  const isTerminal = exec ? TERMINAL_EXEC_STATUSES.has(normStatus(exec.status)) : false;
  const canRerunFailed = Boolean(exec && isTerminal);

  const tasksByNodeKey = new Map<string, TaskInstance[]>();
  for (const t of detail?.tasks ?? []) {
    const arr = tasksByNodeKey.get(t.node_key) ?? [];
    arr.push(t);
    tasksByNodeKey.set(t.node_key, arr);
  }

  const visibleTasks = selectedNodeFilter
    ? (detail?.tasks ?? []).filter((t) => t.node_key === selectedNodeFilter)
    : (detail?.tasks ?? []);

  const selectedTask = (detail?.tasks ?? []).find((t) => t.id === selectedTaskId) ?? null;

  const dagPositions = dagDef ? ensurePositions(dagDef) : null;
  const dagBounds = dagDef && dagPositions ? computeCanvasBounds(dagDef.nodes, dagPositions) : null;

  const handleRerunFailed = async () => {
    if (!exec) return;
    setRerunning(true);
    try {
      const next = await api.rerunExecution(exec.id, { mode: 'from_failed' });
      toast(`Started rerun ${shortId(next.id)}`, 'success');
      onRefreshAll();
      if (onOpenExecution && next?.id) onOpenExecution(next.id);
    } catch (err) {
      toast(`Rerun failed: ${(err as Error).message}`, 'error');
    } finally {
      setRerunning(false);
    }
  };

  const handleRerunFromNode = async (nodeKey: string) => {
    if (!exec) return;
    setRerunning(true);
    try {
      const next = await api.rerunExecution(exec.id, { mode: 'from_nodes', nodes: [nodeKey] });
      toast(`Started rerun from "${nodeKey}" (${shortId(next.id)})`, 'success');
      onRefreshAll();
      if (onOpenExecution && next?.id) onOpenExecution(next.id);
    } catch (err) {
      toast(`Rerun failed: ${(err as Error).message}`, 'error');
    } finally {
      setRerunning(false);
    }
  };

  const streamFilteredLines = useMemo(
    () => (streamFilter === 'all' ? logLines : logLines.filter((l) => l.stream === streamFilter)),
    [logLines, streamFilter]
  );

  const searchLower = logSearch.trim().toLowerCase();

  const matchingSeqs = useMemo(() => {
    if (!searchLower) return [];
    const seqs: number[] = [];
    for (const line of streamFilteredLines) {
      if (stripAnsi(line.text).toLowerCase().includes(searchLower)) {
        seqs.push(line.seq);
      }
    }
    return seqs;
  }, [streamFilteredLines, searchLower]);

  const matchingSeqSet = useMemo(() => new Set(matchingSeqs), [matchingSeqs]);

  useEffect(() => {
    setActiveMatchIdx(0);
  }, [searchLower, streamFilter, selectedAttemptId]);

  useEffect(() => {
    if (matchingSeqs.length > 0 && activeMatchIdx >= matchingSeqs.length) {
      setActiveMatchIdx(0);
    }
  }, [matchingSeqs.length, activeMatchIdx]);

  const activeMatchSeq =
    matchingSeqs.length > 0
      ? matchingSeqs[Math.min(activeMatchIdx, matchingSeqs.length - 1)]
      : null;

  useEffect(() => {
    if (activeMatchSeq === null || !logConsoleRef.current) return;
    const el = logConsoleRef.current.querySelector(`[data-log-seq="${activeMatchSeq}"]`);
    if (el instanceof HTMLElement) {
      el.scrollIntoView({ block: 'center', behavior: 'smooth' });
    }
  }, [activeMatchSeq, matchesOnly]);

  const visibleLines = useMemo(() => {
    if (!searchLower || !matchesOnly) return streamFilteredLines;
    return streamFilteredLines.filter((l) => matchingSeqSet.has(l.seq));
  }, [streamFilteredLines, searchLower, matchesOnly, matchingSeqSet]);

  const stepMatch = (delta: number) => {
    if (matchingSeqs.length === 0) return;
    setFollow(false);
    setActiveMatchIdx((prev) => (prev + delta + matchingSeqs.length) % matchingSeqs.length);
  };

  const workerLabel = selectedAttempt?.worker_id
    ? (workers.find((w) => w.id === selectedAttempt.worker_id)?.worker_key ??
      shortId(selectedAttempt.worker_id))
    : '—';

  const handleCopyId = async () => {
    try {
      await navigator.clipboard.writeText(executionId);
      toast('Copied execution ID', 'info', 2000);
    } catch {
      toast('Clipboard unavailable', 'error', 2000);
    }
  };

  const handleCopyLogs = async () => {
    const text = visibleLines.map((l) => stripAnsi(l.text)).join('\n');
    try {
      await navigator.clipboard.writeText(text);
      toast(`Copied ${visibleLines.length} log line${visibleLines.length === 1 ? '' : 's'}`, 'info', 2200);
    } catch {
      toast('Clipboard unavailable', 'error', 2200);
    }
  };

  const handleDownloadLogs = () => {
    const text = logLines.map((l) => `[${l.seq}][${l.stream}] ${stripAnsi(l.text)}`).join('\n');
    const blob = new Blob([text], { type: 'text/plain;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `schedar-${selectedAttemptId || 'attempt'}.log`;
    document.body.append(a);
    a.click();
    a.remove();
    URL.revokeObjectURL(url);
  };

  const handleScroll = () => {
    const el = logConsoleRef.current;
    if (!el) return;
    const nearBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 40;
    if (nearBottom) {
      setShowJumpBottom(false);
    } else if (logLines.length > 0 && follow) {
      setFollow(false);
      setShowJumpBottom(true);
    }
  };

  const handleJumpBottom = () => {
    const el = logConsoleRef.current;
    if (el) el.scrollTop = el.scrollHeight;
    setFollow(true);
    setShowJumpBottom(false);
  };

  const handleCancelClick = async () => {
    await onCancelExecution(executionId);
    void fetchDetail(executionId, true);
  };

  return (
    <>
      <div className="drawer-backdrop" onClick={onClose} />
      <aside className="drawer" aria-label="Execution details">
        <div className="drawer-header">
          <div className="drawer-title-group">
            <div className="drawer-title-row">
              <h2>{targetLabel}</h2>
              {exec ? <StatusBadge status={exec.status} /> : null}
              {exec && isWorkflow ? (
                <span className="chip pill-wf">
                  wf{exec.workflow_version ? ` v${exec.workflow_version}` : ''}
                </span>
              ) : null}
              {exec?.parent_execution_id ? (
                <button
                  type="button"
                  className="chip pill-reused"
                  onClick={() => onOpenExecution?.(exec.parent_execution_id as string)}
                  title={`Open parent execution ${exec.parent_execution_id}`}
                >
                  rerun of {shortId(exec.parent_execution_id)}
                </button>
              ) : null}
              {exec?.backfill_id ? (
                <span className="chip" title={`Backfill ${exec.backfill_id}`}>
                  backfill
                </span>
              ) : null}
            </div>
            <div className="drawer-id-row">
              <code className="mono">{executionId}</code>
              <button className="btn-link" type="button" onClick={handleCopyId}>
                Copy ID
              </button>
            </div>
          </div>
          <div className="drawer-header-actions">
            {canRerunFailed ? (
              <button
                className="btn btn-sm"
                type="button"
                disabled={rerunning}
                onClick={() => void handleRerunFailed()}
              >
                <IconRefresh size={13} />
                {isWorkflow ? 'Rerun Failed' : 'Rerun'}
              </button>
            ) : null}
            {canCancel ? (
              <button className="btn btn-danger btn-sm" type="button" onClick={handleCancelClick}>
                Cancel Run
              </button>
            ) : null}
            <button className="icon-btn" type="button" aria-label="Close drawer" onClick={onClose}>
              <IconClose />
            </button>
          </div>
        </div>

        <div className="drawer-body">
          {exec ? (
            <div className="detail-meta-grid">
              <div className="meta-box">
                <div className="meta-label">Trigger</div>
                <div className="meta-val">{exec.trigger_kind || 'manual'}</div>
              </div>
              <div className="meta-box">
                <div className="meta-label">Scheduled</div>
                <div className="meta-val">{exec.scheduled_time ? formatDateTime(exec.scheduled_time) : '—'}</div>
              </div>
              <div className="meta-box">
                <div className="meta-label">Started</div>
                <div className="meta-val">{formatDateTime(exec.started_at || exec.created_at)}</div>
              </div>
              <div className="meta-box">
                <div className="meta-label">Duration</div>
                <div className="meta-val mono">{formatDuration(exec.started_at, exec.finished_at)}</div>
              </div>
              {exec.traceparent ? (
                <div className="meta-box" style={{ gridColumn: '1 / -1' }}>
                  <div className="meta-label">Traceparent</div>
                  <div className="meta-val mono" style={{ fontSize: '0.78rem', wordBreak: 'break-all' }}>
                    {exec.traceparent}
                  </div>
                </div>
              ) : null}
            </div>
          ) : null}

          {loadError || exec?.error_message ? (
            <div className="detail-error">{loadError || exec?.error_message}</div>
          ) : null}

          {isWorkflow && dagDef && dagPositions && dagBounds ? (
            <div className="drawer-section">
              <div className="drawer-section-head">
                <h3>DAG Topology</h3>
                {selectedNodeFilter ? (
                  <button
                    type="button"
                    className="btn-link"
                    onClick={() => setSelectedNodeFilter(null)}
                  >
                    Show all nodes
                  </button>
                ) : (
                  <span className="muted-text">Click a node to filter tasks</span>
                )}
              </div>
              <div className="exec-dag-panel">
                <svg
                  className="exec-dag-svg"
                  viewBox={`${dagBounds.minX} ${dagBounds.minY} ${dagBounds.width} ${dagBounds.height}`}
                  preserveAspectRatio="xMidYMid meet"
                >
                  <defs>
                    <marker
                      id="exec-dag-arrow"
                      viewBox="0 0 10 10"
                      refX="9"
                      refY="5"
                      markerWidth="6"
                      markerHeight="6"
                      orient="auto-start-reverse"
                    >
                      <path d="M 0 1.5 L 10 5 L 0 8.5 z" fill="var(--line-strong)" />
                    </marker>
                  </defs>
                  {dagDef.edges.map((edge, idx) => {
                    const fromPos = dagPositions[edge.from];
                    const toPos = dagPositions[edge.to];
                    if (!fromPos || !toPos) return null;
                    const { path } = computeBezierEdgePath(fromPos, toPos);
                    return (
                      <path
                        key={`${edge.from}->${edge.to}-${idx}`}
                        d={path}
                        fill="none"
                        stroke={
                          edge.condition === 'on_failure'
                            ? 'var(--danger)'
                            : edge.condition === 'always'
                              ? 'var(--warning)'
                              : 'var(--line-strong)'
                        }
                        strokeWidth={1.6}
                        markerEnd="url(#exec-dag-arrow)"
                      />
                    );
                  })}
                  {dagDef.nodes.map((node) => {
                    const pos = dagPositions[node.key];
                    if (!pos) return null;
                    const nodeTasks = tasksByNodeKey.get(node.key) ?? [];
                    const st = rollupNodeStatus(nodeTasks);
                    const succeededCount = nodeTasks.filter(
                      (t) => normStatus(t.status) === 'succeeded'
                    ).length;
                    const hasReused = nodeTasks.some((t) => Boolean(t.reused_from_attempt_id));
                    const isActive = selectedNodeFilter === node.key;
                    const isMap = node.mode === 'dynamic_map';
                    return (
                      <g
                        key={node.key}
                        transform={`translate(${pos.x}, ${pos.y})`}
                        className={`exec-dag-node st-${st}${isActive ? ' selected' : ''}`}
                        onClick={() => {
                          setSelectedNodeFilter((prev) =>
                            prev === node.key ? null : node.key
                          );
                          const first = nodeTasks[0];
                          if (first) setSelectedTaskId(first.id);
                        }}
                      >
                        <rect width={NODE_WIDTH} height={NODE_HEIGHT} rx={10} />
                        <circle cx={16} cy={20} r={4.5} className="exec-dag-dot" />
                        <text x={28} y={24} className="dag-node-title">
                          {truncateLabel(node.label || node.key, 18)}
                        </text>
                        <text x={14} y={42} className="dag-node-key">
                          {truncateLabel(node.key, 24)}
                        </text>
                        <text x={14} y={62} className="dag-chip-text">
                          {isMap
                            ? `map ${succeededCount}/${nodeTasks.length}`
                            : nodeTasks.length > 1
                              ? `${succeededCount}/${nodeTasks.length} ${st}`
                              : st}
                        </text>
                        {hasReused ? (
                          <g transform={`translate(${NODE_WIDTH - 64}, ${NODE_HEIGHT - 22})`}>
                            <rect width={52} height={15} rx={4} className="dag-chip-map-bg" />
                            <text x={26} y={10.5} textAnchor="middle" className="dag-chip-map-text">
                              reused
                            </text>
                          </g>
                        ) : null}
                      </g>
                    );
                  })}
                </svg>
              </div>
            </div>
          ) : null}

          <div className="drawer-section">
            <div className="drawer-section-head">
              <h3>
                Task Instances{selectedNodeFilter ? ` — ${selectedNodeFilter}` : ''}
              </h3>
              <div className="inline-row" style={{ gap: 10 }}>
                {isWorkflow && isTerminal && selectedTask ? (
                  <button
                    type="button"
                    className="btn btn-sm"
                    disabled={rerunning}
                    onClick={() => void handleRerunFromNode(selectedTask.node_key)}
                  >
                    Rerun From Node
                  </button>
                ) : null}
                <span className="muted-text">
                  {`${visibleTasks.length} task${visibleTasks.length === 1 ? '' : 's'}`}
                </span>
              </div>
            </div>
            <div className="task-list">
              {visibleTasks.map((task) => {
                const pct = Math.max(0, Math.min(100, Number(task.progress_percent ?? 0)));
                const showProgress = pct > 0 || Boolean(task.progress_message);
                return (
                  <div
                    key={task.id}
                    className={`task-card${task.id === selectedTaskId ? ' selected' : ''}`}
                    onClick={() => setSelectedTaskId(task.id)}
                  >
                    <div className="task-card-top">
                      <span className="task-card-title">
                        {task.node_key}
                        {task.reused_from_attempt_id ? (
                          <span className="chip pill-reused" style={{ marginLeft: 6 }}>
                            reused
                          </span>
                        ) : null}
                      </span>
                      <StatusBadge status={task.status} />
                    </div>
                    <div className="task-card-sub">
                      <span>executor: {task.executor_type}</span>
                      <span>group: {task.target_group}</span>
                      {task.task_role &&
                      task.task_role !== 'normal' &&
                      task.task_role !== 'shard' &&
                      task.task_role !== 'broadcast' ? (
                        <span className="chip chip-muted">{task.task_role}</span>
                      ) : null}
                      {task.task_role === 'shard' ? (
                        <span>
                          shard {task.shard_index + 1}/{task.shard_total}
                        </span>
                      ) : null}
                      {task.task_role === 'broadcast' && task.pinned_worker_id ? (
                        <span>
                          worker:{' '}
                          {workers.find((w) => w.id === task.pinned_worker_id)?.worker_key ??
                            shortId(task.pinned_worker_id)}
                        </span>
                      ) : null}
                      <span>
                        attempts: {task.attempt_count} / {task.max_attempts}
                      </span>
                    </div>
                    {showProgress ? (
                      <div className="task-progress">
                        <div className="progress-track">
                          <div className="progress-fill" style={{ width: `${pct}%` }} />
                        </div>
                        <div className="progress-meta mono">
                          <span>{pct}%</span>
                          {task.progress_message ? <span>{task.progress_message}</span> : null}
                        </div>
                      </div>
                    ) : null}
                    {task.error_message ? (
                      <div className="task-card-error text-danger mono">
                        {task.error_code ? `[${task.error_code}] ` : ''}
                        {task.error_message}
                      </div>
                    ) : null}
                  </div>
                );
              })}
            </div>
          </div>

          <div className="drawer-section">
            <div className="drawer-section-head">
              <h3>Task Attempts</h3>
              <span className="muted-text">
                {taskAttempts.length} attempt{taskAttempts.length === 1 ? '' : 's'}
              </span>
            </div>

            {taskAttempts.length > 0 ? (
              <div className="attempt-tabs">
                {taskAttempts.map((att) => (
                  <button
                    key={att.id}
                    type="button"
                    className={`attempt-tab${att.id === selectedAttemptId ? ' active' : ''}`}
                    onClick={() => setSelectedAttemptId(att.id)}
                  >
                    <span>#{att.attempt_no}</span>
                    <StatusBadge status={att.status} />
                  </button>
                ))}
              </div>
            ) : null}

            {selectedAttempt ? (
              <div className="attempt-detail">
                <span>
                  <span className="muted-text">Worker: </span>
                  <code className="mono">{workerLabel}</code>
                </span>
                <span>
                  <span className="muted-text">Exit Code: </span>
                  <code className="mono">
                    {selectedAttempt.exit_code !== null && selectedAttempt.exit_code !== undefined
                      ? String(selectedAttempt.exit_code)
                      : '—'}
                  </code>
                </span>
                <span>
                  <span className="muted-text">Duration: </span>
                  <span className="mono">
                    {formatDuration(
                      selectedAttempt.started_at || selectedAttempt.dispatched_at,
                      selectedAttempt.finished_at
                    )}
                  </span>
                </span>
                <span>
                  <span className="muted-text">Log Size: </span>
                  <span className="mono">
                    {formatBytes(selectedAttempt.log_bytes)}
                    {selectedAttempt.log_truncated ? ' (truncated)' : ''}
                    {selectedAttempt.log_uri ? ' · Archived' : ''}
                  </span>
                </span>
                {selectedAttempt.output_json !== undefined && selectedAttempt.output_json !== null ? (
                  <div style={{ width: '100%' }}>
                    <span className="muted-text">Output: </span>
                    <pre className="mono" style={{ margin: '4px 0 0', fontSize: '0.75rem', whiteSpace: 'pre-wrap', wordBreak: 'break-word' }}>
                      {JSON.stringify(selectedAttempt.output_json, null, 2)}
                    </pre>
                  </div>
                ) : null}
                {selectedAttempt.error_message ? (
                  <div className="text-danger" style={{ width: '100%', wordBreak: 'break-word' }}>
                    {selectedAttempt.error_code ? `[${selectedAttempt.error_code}] ` : ''}
                    {selectedAttempt.error_message}
                  </div>
                ) : null}
              </div>
            ) : null}
          </div>

          <div className="drawer-section log-section">
            <div className="log-toolbar">
              <div className="log-toolbar-left">
                <h3>Logs</h3>
                <span className="sse-pill" data-state={sseMode}>
                  <span className="sse-dot" />
                  <span>{sseText}</span>
                </span>
              </div>

              <div className="log-toolbar-right">
                <div className="stream-filters" role="group" aria-label="Log stream filter">
                  {STREAM_FILTERS.map((f) => (
                    <button
                      key={f.id}
                      type="button"
                      className={`stream-chip${streamFilter === f.id ? ' active' : ''}`}
                      onClick={() => setStreamFilter(f.id)}
                    >
                      {f.label}
                    </button>
                  ))}
                </div>
                <label className="log-check" title="Wrap long lines">
                  <input
                    type="checkbox"
                    checked={wrap}
                    onChange={(ev) => setWrap(ev.target.checked)}
                  />
                  <span>Wrap</span>
                </label>
                <label className="log-check" title="Auto-scroll to latest line">
                  <input
                    type="checkbox"
                    checked={follow}
                    onChange={(ev) => setFollow(ev.target.checked)}
                  />
                  <span>Follow</span>
                </label>
                <button className="btn btn-ghost btn-xs" type="button" onClick={handleCopyLogs}>
                  Copy
                </button>
                <button className="btn btn-ghost btn-xs" type="button" onClick={handleDownloadLogs}>
                  Export
                </button>
              </div>
            </div>

            <div className="log-search-bar">
              <div className="log-search-box">
                <IconSearch size={13} />
                <input
                  type="search"
                  placeholder="Search logs…"
                  aria-label="Search logs"
                  autoComplete="off"
                  value={logSearch}
                  onChange={(ev) => setLogSearch(ev.target.value)}
                  onKeyDown={(ev) => {
                    if (ev.key === 'Enter') {
                      ev.preventDefault();
                      stepMatch(ev.shiftKey ? -1 : 1);
                    }
                  }}
                />
              </div>
              {searchLower ? (
                <div className="log-search-nav">
                  <span className="log-match-count mono">
                    {matchingSeqs.length === 0
                      ? '0 matches'
                      : `${Math.min(activeMatchIdx + 1, matchingSeqs.length)} / ${matchingSeqs.length}`}
                  </span>
                  <button
                    type="button"
                    className="btn btn-ghost btn-xs"
                    title="Previous match (Shift+Enter)"
                    aria-label="Previous match"
                    disabled={matchingSeqs.length === 0}
                    onClick={() => stepMatch(-1)}
                  >
                    ↑
                  </button>
                  <button
                    type="button"
                    className="btn btn-ghost btn-xs"
                    title="Next match (Enter)"
                    aria-label="Next match"
                    disabled={matchingSeqs.length === 0}
                    onClick={() => stepMatch(1)}
                  >
                    ↓
                  </button>
                  <button
                    type="button"
                    className="btn btn-ghost btn-xs"
                    onClick={() => setLogSearch('')}
                  >
                    Clear
                  </button>
                </div>
              ) : null}
              <label className="log-check" title="Show only lines matching the keyword">
                <input
                  type="checkbox"
                  checked={matchesOnly}
                  onChange={(ev) => setMatchesOnly(ev.target.checked)}
                />
                <span>Matches only</span>
              </label>
            </div>

            <div className="log-console-wrap">
              <div
                ref={logConsoleRef}
                className={`log-console${wrap ? ' wrap' : ''}`}
                role="log"
                aria-live="polite"
                onScroll={handleScroll}
              >
                {visibleLines.length === 0 ? (
                  <div className="log-placeholder">
                    {logLines.length === 0
                      ? logPlaceholder
                      : searchLower
                        ? `No log lines matching "${logSearch.trim()}".`
                        : `No ${streamFilter} lines.`}
                  </div>
                ) : (
                  visibleLines.map((line) => {
                    const isActiveMatch = activeMatchSeq !== null && line.seq === activeMatchSeq;
                    const isMatched = searchLower !== '' && matchingSeqSet.has(line.seq);
                    return (
                      <div
                        key={`${line.seq}-${line.stream}`}
                        data-log-seq={line.seq}
                        className={`log-line${isMatched ? ' log-line-match' : ''}${isActiveMatch ? ' log-line-match-active' : ''}`}
                        title={line.ts ? formatDateTime(line.ts) : undefined}
                      >
                        <span className="log-seq">{line.seq}</span>
                        <span className={`log-stream-badge stream-${line.stream}`}>
                          {line.stream}
                        </span>
                        <span className="log-text">
                          {parseAnsiSegments(line.text).map((seg, idx) =>
                            seg.className ? (
                              <span key={idx} className={seg.className}>
                                {renderHighlightedText(seg.text, searchLower, isActiveMatch)}
                              </span>
                            ) : (
                              <span key={idx}>
                                {renderHighlightedText(seg.text, searchLower, isActiveMatch)}
                              </span>
                            )
                          )}
                        </span>
                      </div>
                    );
                  })
                )}
              </div>

              {showJumpBottom ? (
                <button
                  className="btn btn-primary btn-xs jump-bottom-btn"
                  type="button"
                  onClick={handleJumpBottom}
                >
                  ↓ Jump to latest
                </button>
              ) : null}
            </div>
          </div>
        </div>
      </aside>
    </>
  );
}
