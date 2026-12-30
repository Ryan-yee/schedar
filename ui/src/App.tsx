import { type FormEvent, useCallback, useEffect, useMemo, useState } from 'react';
import { api, ApiError, getStoredToken, setStoredToken } from './api/client';
import { AlertsView } from './components/AlertsView';
import { ConfirmModal } from './components/ConfirmModal';
import { ExecutionDrawer } from './components/ExecutionDrawer';
import { ExecutionsView } from './components/ExecutionsView';
import { Footer } from './components/Footer';
import { Header } from './components/Header';
import { IconClose } from './components/Icons';
import { JobModal } from './components/JobModal';
import { JobsView } from './components/JobsView';
import { OverviewView } from './components/OverviewView';
import { SecurityView } from './components/SecurityView';
import { ToastContainer } from './components/ToastContainer';
import { WorkersView } from './components/WorkersView';
import { WorkflowsView } from './components/WorkflowsView';
import { useTheme } from './hooks/useTheme';
import { useToasts } from './hooks/useToasts';
import type {
  AuthMeResponse,
  ConnectionState,
  Execution,
  Job,
  JobPayload,
  Namespace,
  OidcConfigResponse,
  StatsResponse,
  TargetKind,
  ViewId,
  Worker,
  Workflow,
} from './types/api';
import { ACTIVE_EXEC_STATUSES, normStatus, shortId } from './utils/format';

const POLL_INTERVAL_MS = 5000;
const NS_KEY = 'schedar_namespace';

const VIEW_TITLES: Record<ViewId, string> = {
  overview: 'Overview',
  jobs: 'Jobs',
  workflows: 'Workflows',
  executions: 'Executions',
  workers: 'Workers',
  alerts: 'Alerts',
  security: 'Security',
};

function parseHashView(): ViewId {
  const hash = window.location.hash.replace(/^#/, '') as ViewId;
  return hash in VIEW_TITLES ? hash : 'overview';
}

export function App() {
  const { toggleTheme } = useTheme();
  const { toasts, toast, dismiss } = useToasts();

  const [view, setView] = useState<ViewId>(parseHashView);
  const [namespace, setNamespace] = useState(() => localStorage.getItem(NS_KEY) || 'default');
  const [namespaces, setNamespaces] = useState<Namespace[]>([]);
  const [stats, setStats] = useState<StatsResponse | null>(null);
  const [jobs, setJobs] = useState<Job[]>([]);
  const [workflows, setWorkflows] = useState<Workflow[]>([]);
  const [executions, setExecutions] = useState<Execution[]>([]);
  const [workers, setWorkers] = useState<Worker[]>([]);
  const [backfillDraftTarget, setBackfillDraftTarget] = useState<{
    targetKind: TargetKind;
    targetId: string;
  } | null>(null);
  const [authMe, setAuthMe] = useState<AuthMeResponse | null>(null);
  const [oidcConfig, setOidcConfig] = useState<OidcConfigResponse | null>(null);
  const [authModalOpen, setAuthModalOpen] = useState(false);
  const [tokenInput, setTokenInput] = useState(() => getStoredToken());

  const [autoRefresh, setAutoRefresh] = useState(true);
  const [connectionState, setConnectionState] = useState<ConnectionState>('connecting');
  const [lastUpdated, setLastUpdated] = useState<Date | null>(null);
  const [bannerError, setBannerError] = useState<string | null>(null);
  const [mobileOpen, setMobileOpen] = useState(false);

  const [jobModalOpen, setJobModalOpen] = useState(false);
  const [editingJob, setEditingJob] = useState<Job | null>(null);
  const [confirmJob, setConfirmJob] = useState<Job | null>(null);
  const [drawerExecutionId, setDrawerExecutionId] = useState<string | null>(null);

  const jobsById = useMemo(() => {
    const map = new Map<string, Job>();
    for (const job of jobs) map.set(job.id, job);
    return map;
  }, [jobs]);

  const workflowsById = useMemo(() => {
    const map = new Map<string, Workflow>();
    for (const wf of workflows) map.set(wf.id, wf);
    return map;
  }, [workflows]);

  const runningCount = useMemo(
    () => executions.filter((e) => ACTIVE_EXEC_STATUSES.has(normStatus(e.status))).length,
    [executions]
  );

  const workersOnlineCount = useMemo(
    () => workers.filter((w) => normStatus(w.status) === 'online').length,
    [workers]
  );

  const selectView = useCallback((next: ViewId) => {
    setView(next);
    if (window.location.hash !== `#${next}`) {
      history.replaceState(null, '', `#${next}`);
    }
  }, []);

  useEffect(() => {
    const rawHash = window.location.hash;
    if (rawHash.includes('oidc_token=') || rawHash.includes('oidc_error=')) {
      const idx = rawHash.indexOf('oidc_');
      const queryPart = rawHash.slice(idx);
      const params = new URLSearchParams(queryPart);
      const oidcToken = params.get('oidc_token');
      const oidcError = params.get('oidc_error');
      const baseView = rawHash.includes('#')
        ? rawHash.split('&')[0].replace(/#oidc_.*$/, '')
        : '';
      history.replaceState(null, '', baseView || '#overview');
      if (oidcToken) {
        setStoredToken(oidcToken);
        setTokenInput(oidcToken);
        toast('Signed in with SSO', 'success');
      } else if (oidcError) {
        toast(`SSO login failed: ${oidcError}`, 'error', 6000);
      }
    }
    void api
      .oidcConfig()
      .then((cfg) => setOidcConfig(cfg))
      .catch(() => setOidcConfig(null));
  }, [toast]);

  const loadAllData = useCallback(
    async (silent = false) => {
      try {
        const meRes = await api.authMe();
        setAuthMe(meRes);
        const scopedNs = Array.isArray(meRes.namespaces) ? meRes.namespaces : [];
        const isGlobal = meRes.is_global !== false && scopedNs.length === 0;
        const effectiveNs =
          !isGlobal && !scopedNs.includes(namespace) ? scopedNs[0] : namespace;
        if (effectiveNs !== namespace) {
          setNamespace(effectiveNs);
          return;
        }
        const [nsRes, statsRes, jobsRes, wfsRes, execsRes, workersRes] = await Promise.all([
          api.namespaces(),
          api.stats(),
          api.listJobs(effectiveNs),
          api.listWorkflows(effectiveNs),
          api.listExecutions(effectiveNs, 100),
          api.listWorkers(),
        ]);
        setAuthModalOpen(false);
        setNamespaces(Array.isArray(nsRes?.items) ? nsRes.items : []);
        setStats(statsRes);
        setJobs(Array.isArray(jobsRes?.items) ? jobsRes.items : []);
        setWorkflows(Array.isArray(wfsRes?.items) ? wfsRes.items : []);
        setExecutions(Array.isArray(execsRes?.items) ? execsRes.items : []);
        setWorkers(Array.isArray(workersRes?.items) ? workersRes.items : []);
        setConnectionState('ok');
        setLastUpdated(new Date());
        setBannerError(null);
      } catch (err) {
        if (err instanceof ApiError && err.status === 401) {
          setConnectionState('err');
          setAuthModalOpen(true);
          setBannerError('Authentication required. Sign in with SSO or provide a valid API key.');
          return;
        }
        setConnectionState('err');
        if (!silent) {
          setBannerError(`Failed to reach Schedar API: ${(err as Error).message}`);
        }
      }
    },
    [namespace]
  );

  const handleSignOut = () => {
    setStoredToken('');
    setTokenInput('');
    setAuthMe(null);
    setAuthModalOpen(true);
    toast('Signed out', 'info');
  };

  useEffect(() => {
    localStorage.setItem(NS_KEY, namespace);
    void loadAllData(false);
  }, [namespace, loadAllData]);

  useEffect(() => {
    if (!autoRefresh) return;
    const timer = window.setInterval(() => {
      void loadAllData(true);
    }, POLL_INTERVAL_MS);
    return () => window.clearInterval(timer);
  }, [autoRefresh, loadAllData]);

  useEffect(() => {
    const onHashChange = () => setView(parseHashView());
    const onVisibility = () => {
      if (!document.hidden && autoRefresh) void loadAllData(true);
    };
    window.addEventListener('hashchange', onHashChange);
    document.addEventListener('visibilitychange', onVisibility);
    return () => {
      window.removeEventListener('hashchange', onHashChange);
      document.removeEventListener('visibilitychange', onVisibility);
    };
  }, [autoRefresh, loadAllData]);

  useEffect(() => {
    const onKeyDown = (ev: KeyboardEvent) => {
      if (ev.key !== 'Escape') return;
      if (confirmJob) setConfirmJob(null);
      else if (jobModalOpen) {
        setJobModalOpen(false);
        setEditingJob(null);
      } else if (drawerExecutionId) setDrawerExecutionId(null);
      else if (mobileOpen) setMobileOpen(false);
    };
    document.addEventListener('keydown', onKeyDown);
    return () => document.removeEventListener('keydown', onKeyDown);
  }, [confirmJob, jobModalOpen, drawerExecutionId, mobileOpen]);

  const openCreateJob = () => {
    setEditingJob(null);
    setJobModalOpen(true);
  };

  const openEditJob = (job: Job) => {
    setEditingJob(job);
    setJobModalOpen(true);
  };

  const handleSaveJob = async (payload: JobPayload, editingId: string | null) => {
    if (editingId) {
      await api.updateJob(editingId, payload);
      toast(`Updated job "${payload.name}"`, 'success');
    } else {
      await api.createJob(payload);
      toast(`Created job "${payload.name}"`, 'success');
    }
    await loadAllData(true);
  };

  const handleToggleJob = async (job: Job, enabled: boolean) => {
    try {
      if (enabled) await api.enableJob(job.id);
      else await api.disableJob(job.id);
      toast(`${enabled ? 'Enabled' : 'Disabled'} job "${job.name}"`, 'info');
      await loadAllData(true);
    } catch (err) {
      toast(`Failed to update job: ${(err as Error).message}`, 'error');
    }
  };

  const handleTriggerJob = async (job: Job) => {
    try {
      const exec = await api.triggerJob(job.id, {});
      toast(`Triggered "${job.name}" (${shortId(exec.id)})`, 'success');
      await loadAllData(true);
      if (exec?.id) setDrawerExecutionId(exec.id);
    } catch (err) {
      toast(`Failed to trigger job: ${(err as Error).message}`, 'error');
    }
  };

  const handleDeleteConfirmed = async () => {
    if (!confirmJob) return;
    await api.deleteJob(confirmJob.id);
    toast(`Deleted job "${confirmJob.name}"`, 'success');
    await loadAllData(true);
  };

  const handleCancelExecution = async (execId: string) => {
    try {
      await api.cancelExecution(execId);
      toast(`Cancellation requested for ${shortId(execId)}`, 'info');
      await loadAllData(true);
    } catch (err) {
      toast(`Failed to cancel execution: ${(err as Error).message}`, 'error');
    }
  };

  const handleDrainWorker = async (workerId: string) => {
    try {
      const updated = await api.drainWorker(workerId);
      toast(`Draining worker "${updated.worker_key}"`, 'info');
      await loadAllData(true);
    } catch (err) {
      toast(`Failed to drain worker: ${(err as Error).message}`, 'error');
    }
  };

  const handleResumeWorker = async (workerId: string) => {
    try {
      const updated = await api.resumeWorker(workerId);
      toast(`Resumed worker "${updated.worker_key}"`, 'success');
      await loadAllData(true);
    } catch (err) {
      toast(`Failed to resume worker: ${(err as Error).message}`, 'error');
    }
  };

  return (
    <>
      <div className="ambient-backdrop" aria-hidden="true" />
      <div className="ambient-grain" aria-hidden="true" />

      <div className="app-shell">
        <Header
          view={view}
          onSelectView={selectView}
          namespace={namespace}
          namespaces={namespaces}
          onChangeNamespace={setNamespace}
          jobsCount={jobs.length}
          runningCount={runningCount}
          workersCount={workersOnlineCount}
          autoRefresh={autoRefresh}
          onToggleAutoRefresh={() => setAutoRefresh((prev) => !prev)}
          onRefresh={() => void loadAllData(false)}
          onToggleTheme={toggleTheme}
          onNewJob={openCreateJob}
          mobileOpen={mobileOpen}
          onSetMobileOpen={setMobileOpen}
        />

        {bannerError ? (
          <div className="alert-wrap">
            <div className="alert-banner" role="alert">
              <span>{bannerError}</span>
              <button
                className="icon-btn"
                type="button"
                aria-label="Dismiss error"
                onClick={() => setBannerError(null)}
              >
                <IconClose size={14} />
              </button>
            </div>
          </div>
        ) : null}

        <main className="content">
          <div className="page-head">
            <h1 className="page-title" id="page-title">
              {VIEW_TITLES[view]}
            </h1>
          </div>

          {view === 'overview' ? (
            <OverviewView
              namespace={namespace}
              stats={stats}
              jobs={jobs}
              jobsById={jobsById}
              workflowsById={workflowsById}
              executions={executions}
              workers={workers}
              onViewAllExecutions={() => selectView('executions')}
              onInspectExecution={setDrawerExecutionId}
              onCancelExecution={(id) => void handleCancelExecution(id)}
            />
          ) : null}

          {view === 'jobs' ? (
            <JobsView
              jobs={jobs}
              onCreateJob={openCreateJob}
              onEditJob={openEditJob}
              onToggleJob={(job, enabled) => void handleToggleJob(job, enabled)}
              onTriggerJob={(job) => void handleTriggerJob(job)}
              onDeleteJob={setConfirmJob}
            />
          ) : null}

          {view === 'workflows' ? (
            <WorkflowsView
              namespace={namespace}
              workflows={workflows}
              jobs={jobs}
              onRefresh={() => loadAllData(true)}
              onOpenExecution={setDrawerExecutionId}
              onStartBackfill={(workflowId) => {
                setBackfillDraftTarget({ targetKind: 'workflow', targetId: workflowId });
                selectView('executions');
              }}
              toast={toast}
            />
          ) : null}

          {view === 'executions' ? (
            <ExecutionsView
              namespace={namespace}
              executions={executions}
              jobs={jobs}
              workflows={workflows}
              jobsById={jobsById}
              workflowsById={workflowsById}
              retention={stats?.retention}
              backfillDraftTarget={backfillDraftTarget}
              onClearBackfillDraft={() => setBackfillDraftTarget(null)}
              onInspectExecution={setDrawerExecutionId}
              onCancelExecution={(id) => void handleCancelExecution(id)}
              toast={toast}
            />
          ) : null}

          {view === 'workers' ? (
            <WorkersView
              workers={workers}
              onDrainWorker={handleDrainWorker}
              onResumeWorker={handleResumeWorker}
            />
          ) : null}

          {view === 'alerts' ? <AlertsView namespace={namespace} toast={toast} /> : null}

          {view === 'security' ? (
            <SecurityView
              namespace={namespace}
              authMe={authMe}
              retention={stats?.retention}
              onSignOut={handleSignOut}
              toast={toast}
            />
          ) : null}
        </main>

        <Footer connectionState={connectionState} lastUpdated={lastUpdated} />
      </div>

      <JobModal
        open={jobModalOpen}
        namespace={namespace}
        job={editingJob}
        onSave={handleSaveJob}
        onClose={() => {
          setJobModalOpen(false);
          setEditingJob(null);
        }}
      />

      <ConfirmModal
        open={confirmJob !== null}
        title="Delete Job"
        message={
          confirmJob
            ? `Delete job "${confirmJob.name}"? Existing execution history will remain.`
            : ''
        }
        onConfirm={handleDeleteConfirmed}
        onClose={() => setConfirmJob(null)}
      />

      <ExecutionDrawer
        executionId={drawerExecutionId}
        jobsById={jobsById}
        workflowsById={workflowsById}
        workers={workers}
        onClose={() => setDrawerExecutionId(null)}
        onCancelExecution={handleCancelExecution}
        onOpenExecution={setDrawerExecutionId}
        onRefreshAll={() => void loadAllData(true)}
        toast={toast}
      />

      <ToastContainer toasts={toasts} onDismiss={dismiss} />

      {authModalOpen ? (
        <div className="modal-backdrop" role="dialog" aria-modal="true" aria-labelledby="auth-modal-title">
          <div className="modal" style={{ maxWidth: 420 }}>
            <div className="modal-header">
              <h2 id="auth-modal-title">Sign In</h2>
            </div>
            <form
              onSubmit={(ev: FormEvent) => {
                ev.preventDefault();
                setStoredToken(tokenInput);
                void loadAllData(false);
              }}
            >
              <div className="modal-body">
                {oidcConfig?.enabled && oidcConfig.login_url ? (
                  <div style={{ marginBottom: 14 }}>
                    <a
                      className="btn btn-primary btn-block"
                      href={`.${oidcConfig.login_url}?redirect=${encodeURIComponent(window.location.pathname + window.location.hash || '/')}`}
                      style={{ textAlign: 'center', display: 'block', textDecoration: 'none' }}
                    >
                      Sign in with {oidcConfig.provider_name || 'SSO'}
                    </a>
                    <div
                      className="muted-text"
                      style={{ textAlign: 'center', marginTop: 10, fontSize: 12 }}
                    >
                      — or use an API key / token —
                    </div>
                  </div>
                ) : null}
                <label className="field">
                  <span>API Key or Admin Token</span>
                  <input
                    type="password"
                    className="mono"
                    autoFocus={!oidcConfig?.enabled}
                    placeholder="sk_schedar_..."
                    value={tokenInput}
                    onChange={(ev) => setTokenInput(ev.target.value)}
                  />
                </label>
              </div>
              <div className="modal-footer">
                <button type="submit" className="btn btn-primary">
                  Connect
                </button>
              </div>
            </form>
          </div>
        </div>
      ) : null}
    </>
  );
}
