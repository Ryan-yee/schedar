import { type FormEvent, useCallback, useEffect, useState } from 'react';
import { api } from '../api/client';
import type {
  ApiKey,
  AuditLog,
  AuthMeResponse,
  RetentionPolicyInfo,
  Role,
  SecretMetadata,
  ToastKind,
} from '../types/api';
import { formatDateTime } from '../utils/format';
import { IconTrash } from './Icons';

interface SecurityViewProps {
  namespace: string;
  authMe: AuthMeResponse | null;
  retention?: RetentionPolicyInfo;
  onSignOut?: () => void;
  toast: (message: string, kind?: ToastKind, durationMs?: number) => void;
}

type SecurityTab = 'secrets' | 'api-keys' | 'audit';

export function SecurityView({
  namespace,
  authMe,
  retention,
  onSignOut,
  toast,
}: SecurityViewProps) {
  const [tab, setTab] = useState<SecurityTab>('secrets');
  const [secrets, setSecrets] = useState<SecretMetadata[]>([]);
  const [apiKeys, setApiKeys] = useState<ApiKey[]>([]);
  const [auditLogs, setAuditLogs] = useState<AuditLog[]>([]);
  const [error, setError] = useState<string | null>(null);

  const [secretName, setSecretName] = useState('');
  const [secretValue, setSecretValue] = useState('');
  const [secretDesc, setSecretDesc] = useState('');

  const [keyName, setKeyName] = useState('');
  const [keyRole, setKeyRole] = useState<Role>('operator');
  const [keyNamespaces, setKeyNamespaces] = useState('');
  const [revealedToken, setRevealedToken] = useState<string | null>(null);

  const isAdmin = !authMe || authMe.role === 'admin';
  const scopeLabel =
    !authMe || authMe.is_global !== false || !authMe.namespaces?.length
      ? 'all namespaces'
      : `ns: ${authMe.namespaces.join(', ')}`;

  const load = useCallback(async () => {
    setError(null);
    try {
      const secretRes = await api.listSecrets(namespace);
      setSecrets(Array.isArray(secretRes?.items) ? secretRes.items : []);
      if (isAdmin) {
        const [keysRes, auditRes] = await Promise.all([
          api.listApiKeys(),
          api.listAuditLogs(namespace, 100),
        ]);
        setApiKeys(Array.isArray(keysRes?.items) ? keysRes.items : []);
        setAuditLogs(Array.isArray(auditRes?.items) ? auditRes.items : []);
      }
    } catch (err) {
      setError((err as Error).message);
    }
  }, [namespace, isAdmin]);

  useEffect(() => {
    void load();
  }, [load]);

  const handleSaveSecret = async (ev: FormEvent) => {
    ev.preventDefault();
    try {
      await api.upsertSecret({
        namespace,
        name: secretName.trim(),
        value: secretValue,
        description: secretDesc.trim(),
      });
      toast(`Saved secret "${secretName.trim()}"`, 'success');
      setSecretName('');
      setSecretValue('');
      setSecretDesc('');
      await load();
    } catch (err) {
      toast((err as Error).message, 'error');
    }
  };

  const handleDeleteSecret = async (name: string) => {
    try {
      await api.deleteSecret(namespace, name);
      toast(`Deleted secret "${name}"`, 'info');
      await load();
    } catch (err) {
      toast((err as Error).message, 'error');
    }
  };

  const handleCreateKey = async (ev: FormEvent) => {
    ev.preventDefault();
    try {
      const parsedNamespaces = keyNamespaces
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean);
      const res = await api.createApiKey({
        name: keyName.trim(),
        role: keyRole,
        namespaces: parsedNamespaces,
      });
      setRevealedToken(res.token);
      setKeyName('');
      setKeyNamespaces('');
      toast(`Created API key "${res.api_key.name}"`, 'success');
      await load();
    } catch (err) {
      toast((err as Error).message, 'error');
    }
  };

  const handleRevokeKey = async (key: ApiKey) => {
    try {
      await api.revokeApiKey(key.id);
      toast(`Revoked API key "${key.name}"`, 'info');
      await load();
    } catch (err) {
      toast((err as Error).message, 'error');
    }
  };

  const copyToken = async () => {
    if (!revealedToken) return;
    try {
      await navigator.clipboard.writeText(revealedToken);
      toast('Copied API key token', 'info', 2000);
    } catch {
      toast('Clipboard unavailable', 'error', 2000);
    }
  };

  return (
    <section className="view active" aria-labelledby="page-title">
      <div className="toolbar">
        <div className="stream-filters" role="tablist" aria-label="Security sections">
          <button
            type="button"
            role="tab"
            aria-selected={tab === 'secrets'}
            className={`stream-chip${tab === 'secrets' ? ' active' : ''}`}
            onClick={() => setTab('secrets')}
          >
            Secrets
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={tab === 'api-keys'}
            className={`stream-chip${tab === 'api-keys' ? ' active' : ''}`}
            onClick={() => setTab('api-keys')}
          >
            API Keys
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={tab === 'audit'}
            className={`stream-chip${tab === 'audit' ? ' active' : ''}`}
            onClick={() => setTab('audit')}
          >
            Audit Logs
          </button>
        </div>
        <div className="toolbar-meta" style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
          {tab === 'secrets' && authMe?.active_secret_key_version ? (
            <span className="policy-inline-pill">
              Master Key: v{authMe.active_secret_key_version}
            </span>
          ) : null}
          {tab === 'audit' && retention ? (
            <span className="policy-inline-pill">
              {retention.gc_enabled
                ? `Retention: ${retention.retention_days}d`
                : 'Retention: Unlimited'}
            </span>
          ) : null}
          {authMe ? (
            <span className="tag">
              {authMe.actor} · {authMe.role} · {scopeLabel}
            </span>
          ) : null}
          {authMe?.auth_enabled && onSignOut ? (
            <button type="button" className="btn btn-ghost btn-xs" onClick={onSignOut}>
              Sign out
            </button>
          ) : null}
        </div>
      </div>

      {error ? <div className="form-error">{error}</div> : null}

      {tab === 'secrets' ? (
        <div className="panel panel-bento">
          {authMe && !authMe.secrets_enabled ? (
            <div className="detail-error" style={{ margin: 16 }}>
              Set <code>SCHEDAR_SECRET_MASTER_KEY</code> on the server to store encrypted secrets.
            </div>
          ) : null}

          {isAdmin ? (
            <form onSubmit={handleSaveSecret} style={{ padding: 16, borderBottom: '1px solid var(--border)' }}>
              <div className="form-grid form-grid-3">
                <label className="field">
                  <span>Name</span>
                  <input
                    type="text"
                    className="mono"
                    required
                    placeholder="DB_PASSWORD"
                    value={secretName}
                    onChange={(ev) => setSecretName(ev.target.value)}
                  />
                </label>
                <label className="field">
                  <span>Value</span>
                  <input
                    type="password"
                    className="mono"
                    required
                    placeholder="Enter secret value"
                    value={secretValue}
                    onChange={(ev) => setSecretValue(ev.target.value)}
                  />
                </label>
                <label className="field">
                  <span>Description</span>
                  <div style={{ display: 'flex', gap: 8 }}>
                    <input
                      type="text"
                      placeholder="Optional"
                      value={secretDesc}
                      onChange={(ev) => setSecretDesc(ev.target.value)}
                      style={{ flex: 1 }}
                    />
                    <button className="btn btn-primary btn-sm" type="submit">
                      Save
                    </button>
                  </div>
                </label>
              </div>
            </form>
          ) : null}

          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Name</th>
                  <th>Description</th>
                  <th>Key Version</th>
                  <th>Updated</th>
                  {isAdmin ? <th className="col-actions">Actions</th> : null}
                </tr>
              </thead>
              <tbody>
                {secrets.length === 0 ? (
                  <tr>
                    <td colSpan={isAdmin ? 5 : 4} className="empty-cell">
                      No secrets stored in {namespace}.
                    </td>
                  </tr>
                ) : (
                  secrets.map((s) => (
                    <tr key={s.id}>
                      <td>
                        <code className="mono">{s.name}</code>
                      </td>
                      <td>{s.description || '—'}</td>
                      <td>
                        <span className="tag">v{s.key_version}</span>
                      </td>
                      <td>{formatDateTime(s.updated_at)}</td>
                      {isAdmin ? (
                        <td className="col-actions">
                          <button
                            type="button"
                            className="icon-btn icon-btn-inline danger"
                            aria-label={`Delete secret ${s.name}`}
                            onClick={() => void handleDeleteSecret(s.name)}
                          >
                            <IconTrash />
                          </button>
                        </td>
                      ) : null}
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
        </div>
      ) : null}

      {tab === 'api-keys' ? (
        <div className="panel panel-bento">
          {!isAdmin ? (
            <div className="empty-cell">Admin permission required to manage API keys.</div>
          ) : (
            <>
              {revealedToken ? (
                <div className="alert-banner" style={{ margin: 16 }}>
                  <span className="mono" style={{ wordBreak: 'break-all' }}>
                    Copy once: {revealedToken}
                  </span>
                  <div style={{ display: 'flex', gap: 8 }}>
                    <button type="button" className="btn btn-primary btn-xs" onClick={copyToken}>
                      Copy
                    </button>
                    <button
                      type="button"
                      className="btn btn-ghost btn-xs"
                      onClick={() => setRevealedToken(null)}
                    >
                      Dismiss
                    </button>
                  </div>
                </div>
              ) : null}

              <form onSubmit={handleCreateKey} style={{ padding: 16, borderBottom: '1px solid var(--border)' }}>
                <div className="form-grid form-grid-3">
                  <label className="field">
                    <span>Key Name</span>
                    <input
                      type="text"
                      required
                      placeholder="ci-deployer"
                      value={keyName}
                      onChange={(ev) => setKeyName(ev.target.value)}
                    />
                  </label>
                  <label className="field">
                    <span>Namespaces (comma-separated, empty = all)</span>
                    <input
                      type="text"
                      className="mono"
                      placeholder={
                        authMe && authMe.is_global === false && authMe.namespaces?.length
                          ? authMe.namespaces.join(',')
                          : 'all namespaces'
                      }
                      value={keyNamespaces}
                      onChange={(ev) => setKeyNamespaces(ev.target.value)}
                    />
                  </label>
                  <label className="field">
                    <span>Role</span>
                    <div style={{ display: 'flex', gap: 8 }}>
                      <select
                        value={keyRole}
                        onChange={(ev) => setKeyRole(ev.target.value as Role)}
                        style={{ flex: 1 }}
                      >
                        <option value="viewer">viewer</option>
                        <option value="operator">operator</option>
                        <option value="admin">admin</option>
                      </select>
                      <button className="btn btn-primary btn-sm" type="submit">
                        Create Key
                      </button>
                    </div>
                  </label>
                </div>
              </form>

              <div className="table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Name</th>
                      <th>Prefix</th>
                      <th>Role</th>
                      <th>Scope</th>
                      <th>Status</th>
                      <th>Last Used</th>
                      <th className="col-actions">Actions</th>
                    </tr>
                  </thead>
                  <tbody>
                    {apiKeys.length === 0 ? (
                      <tr>
                        <td colSpan={7} className="empty-cell">
                          No API keys created yet.
                        </td>
                      </tr>
                    ) : (
                      apiKeys.map((k) => (
                        <tr key={k.id}>
                          <td className="cell-primary">{k.name}</td>
                          <td>
                            <code className="mono">{k.key_prefix}…</code>
                          </td>
                          <td>
                            <span className="tag">{k.role}</span>
                          </td>
                          <td>
                            <span className="tag">
                              {!k.namespaces || k.namespaces.length === 0
                                ? '*'
                                : k.namespaces.join(', ')}
                            </span>
                          </td>
                          <td>
                            <span className="tag">{k.enabled ? 'active' : 'revoked'}</span>
                          </td>
                          <td>{k.last_used_at ? formatDateTime(k.last_used_at) : '—'}</td>
                          <td className="col-actions">
                            {k.enabled ? (
                              <button
                                type="button"
                                className="btn btn-danger btn-xs"
                                onClick={() => void handleRevokeKey(k)}
                              >
                                Revoke
                              </button>
                            ) : (
                              '—'
                            )}
                          </td>
                        </tr>
                      ))
                    )}
                  </tbody>
                </table>
              </div>
            </>
          )}
        </div>
      ) : null}

      {tab === 'audit' ? (
        <div className="panel panel-bento">
          {!isAdmin ? (
            <div className="empty-cell">Admin permission required to inspect audit logs.</div>
          ) : (
            <div className="table-wrap">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Time</th>
                    <th>Actor</th>
                    <th>Action</th>
                    <th>Resource</th>
                    <th>Details</th>
                  </tr>
                </thead>
                <tbody>
                  {auditLogs.length === 0 ? (
                    <tr>
                      <td colSpan={5} className="empty-cell">
                        No audit events recorded yet.
                      </td>
                    </tr>
                  ) : (
                    auditLogs.map((log) => (
                      <tr key={log.id}>
                        <td>{formatDateTime(log.created_at)}</td>
                        <td>
                          <div>{log.actor}</div>
                          <div className="cell-sub">{log.role}</div>
                        </td>
                        <td>
                          <code className="mono">{log.action}</code>
                        </td>
                        <td>
                          <span>{log.resource_type}</span>
                          {log.resource_id ? (
                            <div className="cell-sub mono">{log.resource_id}</div>
                          ) : null}
                        </td>
                        <td>
                          <code className="mono">{JSON.stringify(log.detail_json)}</code>
                        </td>
                      </tr>
                    ))
                  )}
                </tbody>
              </table>
            </div>
          )}
        </div>
      ) : null}
    </section>
  );
}
