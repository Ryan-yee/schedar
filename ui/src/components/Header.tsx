import type { Namespace, ViewId } from '../types/api';
import {
  BrandCrest,
  IconBell,
  IconClock,
  IconClose,
  IconMenu,
  IconMoon,
  IconOverview,
  IconRefresh,
  IconServer,
  IconShield,
  IconSun,
  IconTerminal,
  IconWorkflow,
} from './Icons';

interface HeaderProps {
  view: ViewId;
  onSelectView: (view: ViewId) => void;
  namespace: string;
  namespaces: Namespace[];
  onChangeNamespace: (ns: string) => void;
  jobsCount: number;
  runningCount: number;
  workersCount: number;
  autoRefresh: boolean;
  onToggleAutoRefresh: () => void;
  onRefresh: () => void;
  onToggleTheme: () => void;
  onNewJob: () => void;
  mobileOpen: boolean;
  onSetMobileOpen: (open: boolean) => void;
}

const NAV_ITEMS: { id: ViewId; label: string }[] = [
  { id: 'overview', label: 'Overview' },
  { id: 'jobs', label: 'Jobs' },
  { id: 'workflows', label: 'Workflows' },
  { id: 'executions', label: 'Executions' },
  { id: 'workers', label: 'Workers' },
  { id: 'alerts', label: 'Alerts' },
  { id: 'security', label: 'Security' },
];

function NavIcon({ id }: { id: ViewId }) {
  if (id === 'overview') return <IconOverview />;
  if (id === 'jobs') return <IconClock size={16} />;
  if (id === 'workflows') return <IconWorkflow size={16} />;
  if (id === 'executions') return <IconTerminal />;
  if (id === 'alerts') return <IconBell size={16} />;
  if (id === 'security') return <IconShield size={16} />;
  return <IconServer size={16} />;
}

export function Header({
  view,
  onSelectView,
  namespace,
  namespaces,
  onChangeNamespace,
  jobsCount,
  runningCount,
  workersCount,
  autoRefresh,
  onToggleAutoRefresh,
  onRefresh,
  onToggleTheme,
  onNewJob,
  mobileOpen,
  onSetMobileOpen,
}: HeaderProps) {
  const nsNames = Array.from(new Set(['default', namespace, ...namespaces.map((n) => n.name)]));

  return (
    <>
      <aside className={`sidebar${mobileOpen ? ' open' : ''}`} id="sidebar" aria-label="Mobile navigation">
        <div className="drawer-brand">
          <span className="brand-mark">
            <BrandCrest size={26} />
          </span>
          <span className="brand-name">Schedar</span>
          <button
            className="icon-btn sidebar-close"
            id="btn-sidebar-close"
            type="button"
            aria-label="Close navigation"
            onClick={() => onSetMobileOpen(false)}
          >
            <IconClose />
          </button>
        </div>

        <nav className="drawer-nav">
          {NAV_ITEMS.map((item) => (
            <button
              key={item.id}
              type="button"
              className={`nav-item${view === item.id ? ' active' : ''}`}
              onClick={() => {
                onSelectView(item.id);
                onSetMobileOpen(false);
              }}
            >
              <NavIcon id={item.id} />
              <span>{item.label}</span>
            </button>
          ))}
        </nav>

        <div className="drawer-nav-footer">
          <button
            className="btn btn-primary btn-block"
            type="button"
            onClick={() => {
              onSetMobileOpen(false);
              onNewJob();
            }}
          >
            + New Job
          </button>
        </div>
      </aside>

      {mobileOpen ? (
        <div
          className="sidebar-backdrop"
          id="sidebar-backdrop"
          onClick={() => onSetMobileOpen(false)}
        />
      ) : null}

      <header className="nh-header">
        <div className="nh-header-row">
          <div className="nh-header-left">
            <button
              className="icon-btn menu-btn"
              id="btn-menu"
              type="button"
              aria-label="Open navigation"
              onClick={() => onSetMobileOpen(true)}
            >
              <IconMenu />
            </button>

            <a
              className="brand"
              href="#overview"
              aria-label="Schedar home"
              onClick={(ev) => {
                ev.preventDefault();
                onSelectView('overview');
              }}
            >
              <span className="brand-mark">
                <BrandCrest size={28} />
              </span>
              <span className="brand-name">Schedar</span>
            </a>
          </div>

          <nav className="nh-nav" aria-label="Primary navigation">
            {NAV_ITEMS.map((item) => (
              <button
                key={item.id}
                type="button"
                className={`nav-item nh-nav-link${view === item.id ? ' active' : ''}`}
                onClick={() => onSelectView(item.id)}
              >
                <span>{item.label}</span>
                {item.id === 'jobs' ? <span className="nav-badge">{jobsCount}</span> : null}
                {item.id === 'executions' && runningCount > 0 ? (
                  <span className="nav-badge nav-badge-live">{runningCount}</span>
                ) : null}
                {item.id === 'workers' ? <span className="nav-badge">{workersCount}</span> : null}
              </button>
            ))}
          </nav>

          <div className="nh-header-right">
            <label className="ns-selector" title="Active namespace">
              <select
                id="namespace-select"
                aria-label="Namespace"
                value={namespace}
                onChange={(ev) => onChangeNamespace(ev.target.value)}
              >
                {nsNames.map((name) => (
                  <option key={name} value={name}>
                    {name}
                  </option>
                ))}
              </select>
            </label>

            <button
              className="btn btn-ghost btn-sm"
              id="btn-auto-refresh"
              type="button"
              title="Toggle auto-refresh every 5s"
              aria-pressed={autoRefresh}
              onClick={onToggleAutoRefresh}
            >
              <span className="pulse-dot" />
              <span className="hide-sm">Live</span>
            </button>

            <button
              className="icon-btn"
              id="btn-refresh"
              type="button"
              title="Refresh now"
              aria-label="Refresh now"
              onClick={onRefresh}
            >
              <IconRefresh />
            </button>

            <button
              className="icon-btn"
              id="btn-theme"
              type="button"
              title="Toggle dark/light theme"
              aria-label="Toggle theme"
              onClick={onToggleTheme}
            >
              <IconSun />
              <IconMoon />
            </button>

            <button
              className="btn btn-primary btn-sm hide-sm"
              id="btn-topbar-new-job"
              type="button"
              onClick={onNewJob}
            >
              + New Job
            </button>
          </div>
        </div>
      </header>
    </>
  );
}
