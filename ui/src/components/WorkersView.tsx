import type { Worker } from '../types/api';
import { formatDateTime, formatRelative, normStatus } from '../utils/format';
import { StatusBadge } from './StatusBadge';

export function WorkersView({ workers }: { workers: Worker[] }) {
  let online = 0;
  let draining = 0;
  let offline = 0;
  let usedTotal = 0;
  let maxTotal = 0;

  for (const w of workers) {
    const s = normStatus(w.status);
    if (s === 'online') {
      online++;
      usedTotal += Number(w.used_slots || 0);
      maxTotal += Number(w.max_slots || 0);
    } else if (s === 'draining') {
      draining++;
      usedTotal += Number(w.used_slots || 0);
      maxTotal += Number(w.max_slots || 0);
    } else {
      offline++;
    }
  }

  return (
    <section className="view active" aria-labelledby="page-title">
      <div className="summary-strip">
        <div className="summary-chip">
          <span className="chip-dot chip-online" />
          <strong>{online}</strong> Online
        </div>
        <div className="summary-chip">
          <span className="chip-dot chip-draining" />
          <strong>{draining}</strong> Draining
        </div>
        <div className="summary-chip">
          <span className="chip-dot chip-offline" />
          <strong>{offline}</strong> Offline
        </div>
        <div className="summary-chip summary-chip-gold">
          <strong>
            {usedTotal} / {maxTotal}
          </strong>{' '}
          Slots
        </div>
      </div>

      <div className="panel panel-bento">
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Worker Key</th>
                <th>Group</th>
                <th>Tags</th>
                <th>Executors</th>
                <th>Slots</th>
                <th>Status</th>
                <th>Last Heartbeat</th>
              </tr>
            </thead>
            <tbody>
              {workers.length === 0 ? (
                <tr>
                  <td colSpan={7} className="empty-cell">
                    No workers registered.
                  </td>
                </tr>
              ) : (
                workers.map((w) => {
                  const used = Number(w.used_slots || 0);
                  const max = Math.max(0, Number(w.max_slots || 0));
                  const pct = max > 0 ? Math.min(100, (used / max) * 100) : 0;
                  const fillCls = pct >= 100 ? 'full' : pct >= 75 ? 'high' : '';
                  return (
                    <tr key={w.id}>
                      <td>
                        <div className="cell-primary">{w.worker_key}</div>
                        <div className="cell-sub mono" title={w.id}>
                          {w.id}
                        </div>
                      </td>
                      <td>{w.worker_group || 'default'}</td>
                      <td>
                        {w.tags.length > 0 ? (
                          <div className="tag-list">
                            {w.tags.map((tag) => (
                              <span key={tag} className="tag">
                                {tag}
                              </span>
                            ))}
                          </div>
                        ) : (
                          '—'
                        )}
                      </td>
                      <td>
                        {w.executors.length > 0 ? (
                          <div className="tag-list">
                            {w.executors.map((ex) => (
                              <span key={ex} className="tag">
                                {ex}
                              </span>
                            ))}
                          </div>
                        ) : (
                          '—'
                        )}
                      </td>
                      <td>
                        <div className="slot-cell">
                          <div className="slot-meta">
                            <span>
                              {used} / {max}
                            </span>
                            <span>{Math.round(pct)}%</span>
                          </div>
                          <div className="slot-bar">
                            <div className={`slot-fill ${fillCls}`} style={{ width: `${pct}%` }} />
                          </div>
                        </div>
                      </td>
                      <td>
                        <StatusBadge status={w.status} />
                      </td>
                      <td title={formatDateTime(w.last_heartbeat_at)}>
                        {formatRelative(w.last_heartbeat_at)}
                      </td>
                    </tr>
                  );
                })
              )}
            </tbody>
          </table>
        </div>
      </div>
    </section>
  );
}
