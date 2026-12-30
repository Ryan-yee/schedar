import type {
  DagEdge,
  DagEdgeCondition,
  DagNode,
  DagNodeMode,
  DynamicMapEmptyPolicy,
  ExecutorType,
} from '../../types/api';
import { defaultExecutorConfig, EXECUTOR_LABELS } from '../../utils/dag';
import { IconTrash } from '../Icons';
import { EXECUTOR_TYPES, formatCommandList, parseCommandList } from './types';

interface DagInspectorProps {
  selectedNode: DagNode | null;
  selectedEdge: DagEdge | null;
  upstreamNodeKeys: string[];
  availableConnectTargets: DagNode[];
  rawCfgMode: boolean;
  connectTargetKey: string;
  onToggleRawCfgMode: () => void;
  onConnectTargetChange: (key: string) => void;
  onUpdateNode: (patch: Partial<DagNode>) => void;
  onRenameNode: (newKey: string) => void;
  onDeleteNode: (key: string) => void;
  onAddEdge: (from: string, to: string) => void;
  onUpdateEdge: (patch: Partial<DagEdge>) => void;
  onDeleteEdge: () => void;
  onError: (msg: string) => void;
}

export function DagInspector({
  selectedNode,
  selectedEdge,
  upstreamNodeKeys,
  availableConnectTargets,
  rawCfgMode,
  connectTargetKey,
  onToggleRawCfgMode,
  onConnectTargetChange,
  onUpdateNode,
  onRenameNode,
  onDeleteNode,
  onAddEdge,
  onUpdateEdge,
  onDeleteEdge,
  onError,
}: DagInspectorProps) {
  const renderExecutorFields = (node: DagNode) => {
    const cfg = node.executor_config ?? {};
    const setCfg = (key: string, val: unknown) => {
      onUpdateNode({ executor_config: { ...cfg, [key]: val } });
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
                  onUpdateNode({ executor_config: parsed as Record<string, unknown> });
                }
              } catch {
                onError(`Invalid executor_config JSON on node "${node.key}".`);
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
    <aside className="dag-inspector">
      {selectedNode ? (
        <div className="dag-inspector-body">
          <div className="dag-inspector-head">
            <span>Node Inspector</span>
            <button
              type="button"
              className="btn btn-sm btn-danger"
              onClick={() => onDeleteNode(selectedNode.key)}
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
              onChange={(ev) => onRenameNode(ev.target.value)}
            />
          </label>
          <label className="field">
            <span>Label</span>
            <input
              value={selectedNode.label ?? ''}
              onChange={(ev) => onUpdateNode({ label: ev.target.value })}
            />
          </label>

          <div className="field-row">
            <label className="field">
              <span>Executor</span>
              <select
                value={selectedNode.executor_type}
                onChange={(ev) => {
                  const nextExec = ev.target.value as ExecutorType;
                  onUpdateNode({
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
                  onUpdateNode({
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
                  onUpdateNode({ shard_total: Math.max(1, Number(ev.target.value) || 1) })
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
                    onUpdateNode({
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
                          onUpdateNode({
                            map_config: {
                              map_from: suggested,
                              max_concurrency: selectedNode.map_config?.max_concurrency ?? 10,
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
                      onUpdateNode({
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
                      onUpdateNode({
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
                    onUpdateNode({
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
                <code className="mono">{`{{nodes.${selectedNode.key}.outputs}}`}</code> downstream.
              </div>
            </div>
          ) : null}

          <div className="dag-inspector-subhead">
            <span>Executor Config</span>
            <button type="button" className="link-btn" onClick={onToggleRawCfgMode}>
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
                onChange={(ev) => onUpdateNode({ target_group: ev.target.value })}
              />
            </label>
            <label className="field">
              <span>Max Attempts</span>
              <input
                type="number"
                min={1}
                value={selectedNode.max_attempts}
                onChange={(ev) =>
                  onUpdateNode({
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
                onUpdateNode({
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
                onUpdateNode({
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
                onUpdateNode({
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
                  onChange={(ev) => onConnectTargetChange(ev.target.value)}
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
                      onAddEdge(selectedNode.key, connectTargetKey);
                      onConnectTargetChange('');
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
            <button type="button" className="btn btn-sm btn-danger" onClick={onDeleteEdge}>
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
                onUpdateEdge({ condition: ev.target.value as DagEdgeCondition })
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
              onChange={(ev) => onUpdateEdge({ expr: ev.target.value || null })}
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
  );
}
