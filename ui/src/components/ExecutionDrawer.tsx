import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { api, openAttemptLogStream } from '../api/client';
import type {
  ExecutionDetail,
  Job,
  LogChunk,
  LogStream,
  LogStreamFilter,
  SseStateMode,
  ToastKind,
  Worker,
} from '../types/api';
import { parseAnsiSegments, stripAnsi } from '../utils/ansi';
import {
  ACTIVE_EXEC_STATUSES,
  formatBytes,
  formatDateTime,
  formatDuration,
  normStatus,
  shortId,
  TERMINAL_ATTEMPT_STATUSES,
} from '../utils/format';
import { IconClose } from './Icons';
import { StatusBadge } from './StatusBadge';

interface ExecutionDrawerProps {
  executionId: string | null;
  jobsById: Map<string, Job>;
  workers: Worker[];
  onClose: () => void;
  onCancelExecution: (execId: string) => Promise<void>;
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
  workers,
  onClose,
  onCancelExecution,
  onRefreshAll,
  toast,
}: ExecutionDrawerProps) {
  const [detail, setDetail] = useState<ExecutionDetail | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [selectedTaskId, setSelectedTaskId] = useState<string | null>(null);
  const [selectedAttemptId, setSelectedAttemptId] = useState<string | null>(null);

  const [logLines, setLogLines] = useState<LogChunk[]>([]);
  const [logPlaceholder, setLogPlaceholder] = useState('Select an attempt to view logs.');
  const [streamFilter, setStreamFilter] = useState<LogStreamFilter>('all');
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
    setLoadError(null);
    setLogLines([]);
    setLogPlaceholder('Loading execution details…');
    void fetchDetail(executionId, false);
  }, [executionId, fetchDetail]);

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
    if (!executionId || !selectedAttemptId) return;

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
      try {
        const res = await api.getAttemptLogs(selectedAttemptId, 0, 500);
        if (cancelled) return;
        const items = Array.isArray(res?.items) ? res.items : [];
        for (const item of items) {
          const seq = Number(item.seq);
          if (Number.isFinite(seq) && seq > lastSeq) lastSeq = seq;
        }
        appendChunks(items);
        if (items.length === 0) {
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
  }, [executionId, selectedAttemptId, selectedAttemptIsTerminal, selectedAttempt?.status, fetchDetail, onRefreshAll]);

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
  const targetLabel = exec
    ? (jobsById.get(exec.target_id)?.name ?? shortId(exec.target_id))
    : 'Execution';
  const canCancel =
    exec && ACTIVE_EXEC_STATUSES.has(normStatus(exec.status)) && normStatus(exec.status) !== 'canceling';

  const visibleLines =
    streamFilter === 'all' ? logLines : logLines.filter((l) => l.stream === streamFilter);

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
            </div>
            <div className="drawer-id-row">
              <code className="mono">{executionId}</code>
              <button className="btn-link" type="button" onClick={handleCopyId}>
                Copy ID
              </button>
            </div>
          </div>
          <div className="drawer-header-actions">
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

          <div className="drawer-section">
            <div className="drawer-section-head">
              <h3>Task Instances</h3>
              <span className="muted-text">
                {detail ? `${detail.tasks.length} task${detail.tasks.length === 1 ? '' : 's'}` : '0 tasks'}
              </span>
            </div>
            <div className="task-list">
              {(detail?.tasks ?? []).map((task) => (
                <div
                  key={task.id}
                  className={`task-card${task.id === selectedTaskId ? ' selected' : ''}`}
                  onClick={() => setSelectedTaskId(task.id)}
                >
                  <div className="task-card-top">
                    <span className="task-card-title">{task.node_key}</span>
                    <StatusBadge status={task.status} />
                  </div>
                  <div className="task-card-sub">
                    <span>executor: {task.executor_type}</span>
                    <span>group: {task.target_group}</span>
                    {task.task_role && task.task_role !== 'normal' && task.task_role !== 'shard' && task.task_role !== 'broadcast' ? (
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
                </div>
              ))}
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
                    {logLines.length === 0 ? logPlaceholder : `No ${streamFilter} lines.`}
                  </div>
                ) : (
                  visibleLines.map((line) => (
                    <div
                      key={`${line.seq}-${line.stream}`}
                      className="log-line"
                      title={line.ts ? formatDateTime(line.ts) : undefined}
                    >
                      <span className="log-seq">{line.seq}</span>
                      <span className={`log-stream-badge stream-${line.stream}`}>{line.stream}</span>
                      <span className="log-text">
                        {parseAnsiSegments(line.text).map((seg, idx) =>
                          seg.className ? (
                            <span key={idx} className={seg.className}>
                              {seg.text}
                            </span>
                          ) : (
                            seg.text
                          )
                        )}
                      </span>
                    </div>
                  ))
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
