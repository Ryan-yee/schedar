import { normStatus } from '../utils/format';

export function StatusBadge({ status }: { status: string | null | undefined }) {
  const s = normStatus(status);
  let cls = 'badge-muted';
  if (['succeeded', 'online', 'enabled'].includes(s)) cls = 'badge-success';
  else if (['failed', 'lost', 'offline'].includes(s)) cls = 'badge-danger';
  else if (['running', 'dispatched'].includes(s)) cls = 'badge-info';
  else if (['pending', 'canceling', 'retry_wait', 'draining'].includes(s)) cls = 'badge-warning';
  else if (['ready'].includes(s)) cls = 'badge-accent';

  return (
    <span className={`badge ${cls} badge-${s}`}>
      <span className="badge-dot" aria-hidden="true" />
      <span>{s}</span>
    </span>
  );
}
