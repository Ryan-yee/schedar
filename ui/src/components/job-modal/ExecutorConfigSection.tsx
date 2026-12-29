import type { DispatchMode, ExecutorType } from '../../types/api';
import type { ExecutorFormState } from './helpers';

interface ExecutorConfigSectionProps {
  executorType: ExecutorType;
  dispatchMode: DispatchMode;
  shardTotal: string;
  targetGroup: string;
  targetTags: string;
  secretRefs: string;
  rawMode: boolean;
  rawConfig: string;
  execState: ExecutorFormState;
  onExecutorTypeChange: (value: ExecutorType) => void;
  onDispatchModeChange: (value: DispatchMode) => void;
  onShardTotalChange: (value: string) => void;
  onTargetGroupChange: (value: string) => void;
  onTargetTagsChange: (value: string) => void;
  onSecretRefsChange: (value: string) => void;
  onToggleRawMode: (checked: boolean) => void;
  onRawConfigChange: (value: string) => void;
  onExecStatePatch: (patch: Partial<ExecutorFormState>) => void;
}

export function ExecutorConfigSection({
  executorType,
  dispatchMode,
  shardTotal,
  targetGroup,
  targetTags,
  secretRefs,
  rawMode,
  rawConfig,
  execState,
  onExecutorTypeChange,
  onDispatchModeChange,
  onShardTotalChange,
  onTargetGroupChange,
  onTargetTagsChange,
  onSecretRefsChange,
  onToggleRawMode,
  onRawConfigChange,
  onExecStatePatch,
}: ExecutorConfigSectionProps) {
  return (
    <>
      <div className="form-section-title">
        <span>Executor</span>
        <label className="inline-check">
          <input
            type="checkbox"
            checked={rawMode}
            onChange={(ev) => onToggleRawMode(ev.target.checked)}
          />
          <span>Raw JSON</span>
        </label>
      </div>

      <div className="form-grid form-grid-3">
        <label className="field">
          <span>Executor Type</span>
          <select
            value={executorType}
            onChange={(ev) => onExecutorTypeChange(ev.target.value as ExecutorType)}
          >
            <option value="shell">shell</option>
            <option value="http">http</option>
            <option value="grpc">grpc</option>
            <option value="docker">docker</option>
            <option value="k8s_job">k8s_job</option>
            <option value="sdk">sdk</option>
          </select>
        </label>
        <label className="field">
          <span>Dispatch Mode</span>
          <select
            value={dispatchMode}
            onChange={(ev) => onDispatchModeChange(ev.target.value as DispatchMode)}
          >
            <option value="normal">normal</option>
            <option value="shard">shard</option>
            <option value="broadcast">broadcast</option>
            <option value="map_reduce">map_reduce</option>
          </select>
        </label>
        {dispatchMode === 'shard' ? (
          <label className="field">
            <span>Shard Count</span>
            <input
              type="number"
              min={1}
              max={1024}
              value={shardTotal}
              onChange={(ev) => onShardTotalChange(ev.target.value)}
            />
          </label>
        ) : executorType === 'sdk' ? (
          <label className="field">
            <span>
              SDK Handler Name <em>*</em>
            </span>
            <input
              type="text"
              className="mono"
              placeholder="process_order"
              value={execState.sdkHandler}
              onChange={(ev) => onExecStatePatch({ sdkHandler: ev.target.value })}
            />
          </label>
        ) : (
          <label className="field">
            <span>Target Group</span>
            <input
              type="text"
              value={targetGroup}
              placeholder="default"
              onChange={(ev) => onTargetGroupChange(ev.target.value)}
            />
          </label>
        )}
      </div>

      <div className={dispatchMode === 'shard' ? 'form-grid' : undefined}>
        {dispatchMode === 'shard' ? (
          <label className="field">
            <span>Target Group</span>
            <input
              type="text"
              value={targetGroup}
              placeholder="default"
              onChange={(ev) => onTargetGroupChange(ev.target.value)}
            />
          </label>
        ) : null}
        <label className="field">
          <span>Target Tags</span>
          <input
            type="text"
            value={targetTags}
            placeholder="linux, zone-a"
            onChange={(ev) => onTargetTagsChange(ev.target.value)}
          />
        </label>
      </div>

      <label className="field">
        <span>Secret Refs (comma-separated names)</span>
        <input
          type="text"
          className="mono"
          value={secretRefs}
          placeholder="DB_PASSWORD, API_TOKEN"
          onChange={(ev) => onSecretRefsChange(ev.target.value)}
        />
      </label>

      {rawMode ? (
        <label className="field">
          <span>executor_config JSON</span>
          <textarea
            className="mono"
            rows={6}
            spellCheck={false}
            value={rawConfig}
            onChange={(ev) => onRawConfigChange(ev.target.value)}
          />
        </label>
      ) : executorType === 'shell' ? (
        <>
          <div className="form-grid">
            <label className="field">
              <span>
                Command <em>*</em>
              </span>
              <input
                type="text"
                className="mono"
                placeholder="/bin/sh"
                value={execState.shellCommand}
                onChange={(ev) => onExecStatePatch({ shellCommand: ev.target.value })}
              />
            </label>
            <label className="field">
              <span>Working Directory</span>
              <input
                type="text"
                className="mono"
                placeholder="/var/lib/schedar"
                value={execState.shellWorkingDir}
                onChange={(ev) => onExecStatePatch({ shellWorkingDir: ev.target.value })}
              />
            </label>
          </div>
          <label className="field">
            <span>Arguments (one per line)</span>
            <textarea
              className="mono"
              rows={2}
              placeholder={'-c\necho hello from schedar'}
              value={execState.shellArgs}
              onChange={(ev) => onExecStatePatch({ shellArgs: ev.target.value })}
            />
          </label>
          <label className="field">
            <span>Environment JSON (optional)</span>
            <textarea
              className="mono"
              rows={2}
              placeholder='{"ENV": "prod"}'
              value={execState.shellEnv}
              onChange={(ev) => onExecStatePatch({ shellEnv: ev.target.value })}
            />
          </label>
        </>
      ) : executorType === 'grpc' ? (
        <>
          <div className="form-grid">
            <label className="field">
              <span>
                Endpoint <em>*</em>
              </span>
              <input
                type="text"
                className="mono"
                placeholder="http://127.0.0.1:50051"
                value={execState.grpcEndpoint}
                onChange={(ev) => onExecStatePatch({ grpcEndpoint: ev.target.value })}
              />
            </label>
            <label className="field">
              <span>Codec</span>
              <select
                value={execState.grpcCodec}
                onChange={(ev) => onExecStatePatch({ grpcCodec: ev.target.value })}
              >
                <option value="json">json</option>
                <option value="health">health</option>
                <option value="raw_base64">raw_base64</option>
              </select>
            </label>
          </div>
          <div className="form-grid">
            <label className="field">
              <span>Service</span>
              <input
                type="text"
                className="mono"
                placeholder="grpc.health.v1.Health"
                value={execState.grpcService}
                onChange={(ev) => onExecStatePatch({ grpcService: ev.target.value })}
              />
            </label>
            <label className="field">
              <span>
                Method <em>*</em>
              </span>
              <input
                type="text"
                className="mono"
                placeholder="Check"
                value={execState.grpcMethod}
                onChange={(ev) => onExecStatePatch({ grpcMethod: ev.target.value })}
              />
            </label>
          </div>
          <label className="field">
            <span>Payload</span>
            <textarea
              className="mono"
              rows={2}
              placeholder='{"service": ""}'
              value={execState.grpcPayload}
              onChange={(ev) => onExecStatePatch({ grpcPayload: ev.target.value })}
            />
          </label>
        </>
      ) : executorType === 'docker' ? (
        <>
          <div className="form-grid">
            <label className="field">
              <span>
                Image <em>*</em>
              </span>
              <input
                type="text"
                className="mono"
                placeholder="alpine:3.20"
                value={execState.dockerImage}
                onChange={(ev) => onExecStatePatch({ dockerImage: ev.target.value })}
              />
            </label>
            <label className="field">
              <span>Network (optional)</span>
              <input
                type="text"
                className="mono"
                placeholder="bridge"
                value={execState.dockerNetwork}
                onChange={(ev) => onExecStatePatch({ dockerNetwork: ev.target.value })}
              />
            </label>
          </div>
          <label className="field">
            <span>Command &amp; Args (one per line)</span>
            <textarea
              className="mono"
              rows={2}
              placeholder={'sh\n-c\necho hello'}
              value={execState.dockerCommand}
              onChange={(ev) => onExecStatePatch({ dockerCommand: ev.target.value })}
            />
          </label>
        </>
      ) : executorType === 'k8s_job' ? (
        <>
          <div className="form-grid">
            <label className="field">
              <span>
                Image <em>*</em>
              </span>
              <input
                type="text"
                className="mono"
                placeholder="busybox:1.36"
                value={execState.k8sImage}
                onChange={(ev) => onExecStatePatch({ k8sImage: ev.target.value })}
              />
            </label>
            <label className="field">
              <span>K8s Namespace</span>
              <input
                type="text"
                className="mono"
                placeholder="default"
                value={execState.k8sNamespace}
                onChange={(ev) => onExecStatePatch({ k8sNamespace: ev.target.value })}
              />
            </label>
          </div>
          <label className="field">
            <span>Command (one per line)</span>
            <textarea
              className="mono"
              rows={2}
              placeholder={'echo\nhello'}
              value={execState.k8sCommand}
              onChange={(ev) => onExecStatePatch({ k8sCommand: ev.target.value })}
            />
          </label>
          <label className="field">
            <span>API Server (optional, defaults to in-cluster)</span>
            <input
              type="text"
              className="mono"
              placeholder="https://kubernetes.default.svc"
              value={execState.k8sApiServer}
              onChange={(ev) => onExecStatePatch({ k8sApiServer: ev.target.value })}
            />
          </label>
        </>
      ) : executorType === 'sdk' ? (
        <label className="field">
          <span>
            SDK Handler Name <em>*</em>
          </span>
          <input
            type="text"
            className="mono"
            placeholder="process_order"
            value={execState.sdkHandler}
            onChange={(ev) => onExecStatePatch({ sdkHandler: ev.target.value })}
          />
        </label>
      ) : (
        <>
          <div className="form-grid form-grid-http">
            <label className="field">
              <span>Method</span>
              <select
                value={execState.httpMethod}
                onChange={(ev) => onExecStatePatch({ httpMethod: ev.target.value })}
              >
                <option value="GET">GET</option>
                <option value="POST">POST</option>
                <option value="PUT">PUT</option>
                <option value="PATCH">PATCH</option>
                <option value="DELETE">DELETE</option>
              </select>
            </label>
            <label className="field">
              <span>
                URL <em>*</em>
              </span>
              <input
                type="url"
                className="mono"
                placeholder="https://api.example.com/hook"
                value={execState.httpUrl}
                onChange={(ev) => onExecStatePatch({ httpUrl: ev.target.value })}
              />
            </label>
          </div>
          <div className="form-grid">
            <label className="field">
              <span>Headers JSON (optional)</span>
              <textarea
                className="mono"
                rows={2}
                placeholder='{"Content-Type": "application/json"}'
                value={execState.httpHeaders}
                onChange={(ev) => onExecStatePatch({ httpHeaders: ev.target.value })}
              />
            </label>
            <label className="field">
              <span>Request Body (optional)</span>
              <textarea
                className="mono"
                rows={2}
                placeholder='{"event": "ping"}'
                value={execState.httpBody}
                onChange={(ev) => onExecStatePatch({ httpBody: ev.target.value })}
              />
            </label>
          </div>
        </>
      )}

      {!rawMode && dispatchMode === 'map_reduce' ? (
        <div className="mr-wizard-wrap">
          <div className="mr-wizard-grid">
            <div className="mr-step-card">
              <div className="mr-step-title">1. Split (map_root)</div>
              <p className="mr-step-desc">
                The executor above runs first and outputs a JSON object containing a{' '}
                <code className="mono">map_items</code> array (one payload per subtask).
              </p>
            </div>
            <div className="mr-step-card">
              <div className="mr-step-title">2. Map (map_subtask)</div>
              <p className="mr-step-desc">Workers fan out one subtask per item in parallel.</p>
              <label className="field" style={{ marginTop: 6 }}>
                <span>Max Subtasks (optional)</span>
                <input
                  type="number"
                  min={1}
                  max={10000}
                  placeholder="Default"
                  value={execState.mrMaxSubtasks}
                  onChange={(ev) => onExecStatePatch({ mrMaxSubtasks: ev.target.value })}
                />
              </label>
            </div>
            <div className="mr-step-card">
              <div className="mr-step-title">3. Reduce (reduce_config)</div>
              <label className="inline-check" style={{ marginBottom: 6 }}>
                <input
                  type="checkbox"
                  checked={execState.mrEnableReduce}
                  onChange={(ev) => onExecStatePatch({ mrEnableReduce: ev.target.checked })}
                />
                <span>Enable Reduce step</span>
              </label>
              {execState.mrEnableReduce ? (
                executorType === 'http' ? (
                  <label className="field">
                    <span>URL</span>
                    <input
                      type="url"
                      className="mono"
                      placeholder="https://api.example.com/reduce"
                      value={execState.mrReduceUrl}
                      onChange={(ev) => onExecStatePatch({ mrReduceUrl: ev.target.value })}
                    />
                  </label>
                ) : executorType === 'sdk' ? (
                  <label className="field">
                    <span>SDK Handler Name</span>
                    <input
                      type="text"
                      className="mono"
                      placeholder="reduce_orders"
                      value={execState.mrReduceHandler}
                      onChange={(ev) => onExecStatePatch({ mrReduceHandler: ev.target.value })}
                    />
                  </label>
                ) : (
                  <>
                    <label className="field">
                      <span>Command</span>
                      <input
                        type="text"
                        className="mono"
                        value={execState.mrReduceCommand}
                        onChange={(ev) => onExecStatePatch({ mrReduceCommand: ev.target.value })}
                      />
                    </label>
                    <label className="field">
                      <span>Args (one per line)</span>
                      <textarea
                        className="mono"
                        rows={2}
                        value={execState.mrReduceArgs}
                        onChange={(ev) => onExecStatePatch({ mrReduceArgs: ev.target.value })}
                      />
                    </label>
                  </>
                )
              ) : (
                <p className="mr-step-desc">
                  Optional aggregation step after all map subtasks succeed.
                </p>
              )}
            </div>
          </div>
          <div className="hint-text" style={{ marginTop: 6 }}>
            Need multi-stage branching or visual DAG editing? Create a Workflow with a{' '}
            <code className="mono">dynamic_map</code> node.
          </div>
        </div>
      ) : null}
    </>
  );
}
