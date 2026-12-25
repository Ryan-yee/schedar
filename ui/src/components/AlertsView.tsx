import { type FormEvent, useCallback, useEffect, useState } from 'react';
import { api } from '../api/client';
import type {
  AlertChannel,
  AlertChannelKind,
  AlertDelivery,
  AlertEventKind,
  ToastKind,
} from '../types/api';
import { formatDateTime, shortId } from '../utils/format';
import { IconClose, IconTrash } from './Icons';

interface AlertsViewProps {
  namespace: string;
  toast: (message: string, kind?: ToastKind, durationMs?: number) => void;
}

const ALL_EVENTS: { id: AlertEventKind; label: string }[] = [
  { id: 'execution_failed', label: 'Execution failed' },
  { id: 'execution_timed_out', label: 'Execution timed out' },
  { id: 'retry_exhausted', label: 'Retry exhausted' },
];

export function AlertsView({ namespace, toast }: AlertsViewProps) {
  const [tab, setTab] = useState<'channels' | 'deliveries'>('channels');
  const [channels, setChannels] = useState<AlertChannel[]>([]);
  const [deliveries, setDeliveries] = useState<AlertDelivery[]>([]);
  const [loading, setLoading] = useState(false);

  const [modalOpen, setModalOpen] = useState(false);
  const [editing, setEditing] = useState<AlertChannel | null>(null);
  const [name, setName] = useState('');
  const [kind, setKind] = useState<AlertChannelKind>('webhook');
  const [url, setUrl] = useState('');
  const [secret, setSecret] = useState('');
  const [maxRetries, setMaxRetries] = useState('3');
  const [enabled, setEnabled] = useState(true);
  const [events, setEvents] = useState<AlertEventKind[]>([
    'execution_failed',
    'execution_timed_out',
    'retry_exhausted',
  ]);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const loadData = useCallback(async () => {
    setLoading(true);
    try {
      const [chRes, delRes] = await Promise.all([
        api.listAlertChannels(namespace),
        api.listAlertDeliveries(namespace, 100),
      ]);
      setChannels(Array.isArray(chRes?.items) ? chRes.items : []);
      setDeliveries(Array.isArray(delRes?.items) ? delRes.items : []);
    } catch (err) {
      toast(`Failed to load alerts: ${(err as Error).message}`, 'error');
    } finally {
      setLoading(false);
    }
  }, [namespace, toast]);

  useEffect(() => {
    void loadData();
  }, [loadData]);

  const openCreate = () => {
    setEditing(null);
    setName('');
    setKind('webhook');
    setUrl('');
    setSecret('');
    setMaxRetries('3');
    setEnabled(true);
    setEvents(['execution_failed', 'execution_timed_out', 'retry_exhausted']);
    setError(null);
    setModalOpen(true);
  };

  const openEdit = (ch: AlertChannel) => {
    setEditing(ch);
    setName(ch.name);
    setKind(ch.kind);
    setUrl(typeof ch.config_json.url === 'string' ? ch.config_json.url : '');
    setSecret(typeof ch.config_json.secret === 'string' ? ch.config_json.secret : '');
    setMaxRetries(String(ch.max_retries));
    setEnabled(ch.enabled);
    setEvents([...ch.events]);
    setError(null);
    setModalOpen(true);
  };

  const toggleEvent = (evId: AlertEventKind) => {
    setEvents((prev) =>
      prev.includes(evId) ? prev.filter((e) => e !== evId) : [...prev, evId]
    );
  };

  const handleSubmit = async (ev: FormEvent) => {
    ev.preventDefault();
    setError(null);
    const trimmedName = name.trim();
    const trimmedUrl = url.trim();
    if (!trimmedName || !trimmedUrl) {
      setError('Channel name and webhook URL are required.');
      return;
    }
    if (events.length === 0) {
      setError('Select at least one trigger event.');
      return;
    }

    const config_json: Record<string, unknown> = { url: trimmedUrl };
    if (secret.trim()) config_json.secret = secret.trim();

    setSaving(true);
    try {
      const payload = {
        namespace,
        name: trimmedName,
        kind,
        enabled,
        events,
        config_json,
        max_retries: Math.max(1, Number.parseInt(maxRetries, 10) || 3),
      };
      if (editing) {
        await api.updateAlertChannel(editing.id, payload);
        toast(`Updated channel "${trimmedName}"`, 'success');
      } else {
        await api.createAlertChannel(payload);
        toast(`Created channel "${trimmedName}"`, 'success');
      }
      setModalOpen(false);
      await loadData();
    } catch (err) {
      setError((err as Error).message);
    } finally {
      setSaving(false);
    }
  };

  const handleDelete = async (ch: AlertChannel) => {
    try {
      await api.deleteAlertChannel(ch.id);
      toast(`Deleted channel "${ch.name}"`, 'success');
      await loadData();
    } catch (err) {
      toast(`Delete failed: ${(err as Error).message}`, 'error');
    }
  };

  const handleTest = async (ch: AlertChannel) => {
    try {
      const res = await api.testAlertChannel(ch.id);
      if (res.delivered) {
        toast(`Test alert delivered to "${ch.name}" (HTTP ${res.http_status ?? 'ok'})`, 'success');
      } else {
        toast(`Test alert failed: ${res.error ?? 'unknown error'}`, 'error');
      }
    } catch (err) {
      toast(`Test failed: ${(err as Error).message}`, 'error');
    }
  };

  return (
    <section className="view active" aria-labelledby="page-title">
      <div className="toolbar">
        <div className="stream-filters" role="tablist">
          <button
            type="button"
            className={`stream-chip${tab === 'channels' ? ' active' : ''}`}
            onClick={() => setTab('channels')}
          >
            Channels ({channels.length})
          </button>
          <button
            type="button"
            className={`stream-chip${tab === 'deliveries' ? ' active' : ''}`}
            onClick={() => setTab('deliveries')}
          >
            Delivery History ({deliveries.length})
          </button>
        </div>

        <div className="row-actions">
          <button className="btn btn-ghost btn-sm" type="button" onClick={() => void loadData()} disabled={loading}>
            Refresh
          </button>
          <button className="btn btn-primary btn-sm" type="button" onClick={openCreate}>
            + New Channel
          </button>
        </div>
      </div>

      {tab === 'channels' ? (
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Name</th>
                <th>Template</th>
                <th>Events</th>
                <th>Retries</th>
                <th>Status</th>
                <th>Actions</th>
              </tr>
            </thead>
            <tbody>
              {channels.length === 0 ? (
                <tr>
                  <td colSpan={6} className="empty-state">
                    No alert channels configured in <code>{namespace}</code>.
                  </td>
                </tr>
              ) : (
                channels.map((ch) => (
                  <tr key={ch.id}>
                    <td>
                      <div className="job-name">{ch.name}</div>
                      <div className="muted-text mono" style={{ fontSize: '0.78rem' }}>
                        {String(ch.config_json.url ?? '')}
                      </div>
                    </td>
                    <td>
                      <span className="tag">{ch.kind}</span>
                    </td>
                    <td>
                      <div style={{ display: 'flex', flexWrap: 'wrap', gap: 4 }}>
                        {ch.events.map((ev) => (
                          <span key={ev} className="tag">
                            {ev}
                          </span>
                        ))}
                      </div>
                    </td>
                    <td className="mono">{ch.max_retries}</td>
                    <td>
                      <span className="tag">{ch.enabled ? 'enabled' : 'disabled'}</span>
                    </td>
                    <td>
                      <div className="row-actions">
                        <button className="btn btn-ghost btn-xs" type="button" onClick={() => void handleTest(ch)}>
                          Test
                        </button>
                        <button className="btn btn-ghost btn-xs" type="button" onClick={() => openEdit(ch)}>
                          Edit
                        </button>
                        <button
                          className="icon-btn"
                          type="button"
                          aria-label={`Delete ${ch.name}`}
                          onClick={() => void handleDelete(ch)}
                        >
                          <IconTrash />
                        </button>
                      </div>
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      ) : (
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Event</th>
                <th>Execution</th>
                <th>Status</th>
                <th>Attempt</th>
                <th>HTTP</th>
                <th>Error</th>
                <th>Created</th>
              </tr>
            </thead>
            <tbody>
              {deliveries.length === 0 ? (
                <tr>
                  <td colSpan={7} className="empty-state">
                    No alert deliveries recorded yet.
                  </td>
                </tr>
              ) : (
                deliveries.map((d) => (
                  <tr key={d.id}>
                    <td className="mono">{d.event_kind}</td>
                    <td className="mono">{shortId(d.execution_id)}</td>
                    <td>
                      <span className="tag">{d.status}</span>
                    </td>
                    <td className="mono">
                      {d.attempt_count}/{d.max_attempts}
                    </td>
                    <td className="mono">{d.last_http_status ?? '—'}</td>
                    <td className="muted-text">{d.last_error ?? '—'}</td>
                    <td className="muted-text">{formatDateTime(d.created_at)}</td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      )}

      {modalOpen ? (
        <div className="modal-backdrop" role="dialog" aria-modal="true" aria-labelledby="alert-modal-title">
          <div className="modal" style={{ maxWidth: 480 }}>
            <div className="modal-header">
              <h2 id="alert-modal-title">{editing ? `Edit Channel — ${editing.name}` : 'New Alert Channel'}</h2>
              <button className="icon-btn" type="button" onClick={() => setModalOpen(false)} disabled={saving}>
                <IconClose />
              </button>
            </div>
            <form onSubmit={handleSubmit} noValidate>
              <div className="modal-body">
                {error ? <div className="form-error">{error}</div> : null}
                <div className="form-grid">
                  <label className="field">
                    <span>
                      Name <em>*</em>
                    </span>
                    <input
                      type="text"
                      required
                      value={name}
                      onChange={(ev) => setName(ev.target.value)}
                      placeholder="ops-alerts"
                    />
                  </label>
                  <label className="field">
                    <span>Template</span>
                    <select value={kind} onChange={(ev) => setKind(ev.target.value as AlertChannelKind)}>
                      <option value="webhook">webhook</option>
                      <option value="feishu">feishu</option>
                      <option value="slack">slack</option>
                      <option value="dingtalk">dingtalk</option>
                    </select>
                  </label>
                </div>
                <label className="field">
                  <span>
                    Webhook URL <em>*</em>
                  </span>
                  <input
                    type="url"
                    className="mono"
                    required
                    value={url}
                    onChange={(ev) => setUrl(ev.target.value)}
                    placeholder="https://open.feishu.cn/open-apis/bot/v2/hook/..."
                  />
                </label>
                <div className="form-grid">
                  <label className="field">
                    <span>Signing Secret (optional)</span>
                    <input
                      type="password"
                      className="mono"
                      value={secret}
                      onChange={(ev) => setSecret(ev.target.value)}
                      placeholder="Leave empty or *** to keep"
                    />
                  </label>
                  <label className="field">
                    <span>Max Retries</span>
                    <input
                      type="number"
                      min={1}
                      max={20}
                      value={maxRetries}
                      onChange={(ev) => setMaxRetries(ev.target.value)}
                    />
                  </label>
                </div>
                <div className="field">
                  <span>Trigger Events</span>
                  <div style={{ display: 'flex', flexWrap: 'wrap', gap: 12 }}>
                    {ALL_EVENTS.map((ev) => (
                      <label key={ev.id} className="inline-check">
                        <input
                          type="checkbox"
                          checked={events.includes(ev.id)}
                          onChange={() => toggleEvent(ev.id)}
                        />
                        <span>{ev.label}</span>
                      </label>
                    ))}
                  </div>
                </div>
                <label className="inline-check mt-sm">
                  <input
                    type="checkbox"
                    checked={enabled}
                    onChange={(ev) => setEnabled(ev.target.checked)}
                  />
                  <span>Enabled</span>
                </label>
              </div>
              <div className="modal-footer">
                <button type="button" className="btn btn-ghost" onClick={() => setModalOpen(false)} disabled={saving}>
                  Cancel
                </button>
                <button type="submit" className="btn btn-primary" disabled={saving}>
                  {editing ? 'Update' : 'Create'}
                </button>
              </div>
            </form>
          </div>
        </div>
      ) : null}
    </section>
  );
}
