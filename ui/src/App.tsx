import { useCallback, useEffect, useMemo, useState } from 'react';
import { api } from './api/client';
import { ConfirmModal } from './components/ConfirmModal';
import { ExecutionDrawer } from './components/ExecutionDrawer';
import { ExecutionsView } from './components/ExecutionsView';
import { Footer } from './components/Footer';
import { Header } from './components/Header';
import { IconClose } from './components/Icons';
import { JobModal } from './components/JobModal';
import { JobsView } from './components/JobsView';
import { OverviewView } from './components/OverviewView';
import { ToastContainer } from './components/ToastContainer';
import { WorkersView } from './components/WorkersView';
import { useTheme } from './hooks/useTheme';
import { useToasts } from './hooks/useToasts';
import type {
  ConnectionState,
  Execution,
  Job,
  JobPayload,
  Namespace,
  StatsResponse,
  ViewId,
  Worker,
} from './types/api';
import { ACTIVE_EXEC_STATUSES, normStatus, shortId } from './utils/format';

const POLL_INTERVAL_MS = 5000;
const NS_KEY = 'schedar_namespace';

const VIEW_TITLES: Record<ViewId, string> = {
  overview: 'Overview',
  jobs: 'Jobs',
  executions: 'Executions',
  workers: 'Workers',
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
  const [executions, setExecutions] = useState<Execution[]>([]);
  const [workers, setWorkers] = useState<Worker[]>([]);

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

  const loadAllData = useCallback(
    async (silent = false) => {
      try {
        const [nsRes, statsRes, jobsRes, execsRes, workersRes] = await Promise.all([
          api.namespaces(),
          api.stats(),
          api.listJobs(namespace),
          api.listExecutions(namespace, 100),
          api.listWorkers(),
        ]);
        setNamespaces(Array.isArray(nsRes?.items) ? nsRes.items : []);
        setStats(statsRes);
        setJobs(Array.isArray(jobsRes?.items) ? jobsRes.items : []);
        setExecutions(Array.isArray(execsRes?.items) ? execsRes.items : []);
        setWorkers(Array.isArray(workersRes?.items) ? workersRes.items : []);
        setConnectionState('ok');
        setLastUpdated(new Date());
        setBannerError(null);
      } catch (err) {
        setConnectionState('err');
        if (!silent) {
          setBannerError(`Failed to reach Schedar API: ${(err as Error).message}`);
        }
      }
    },
    [namespace]
  );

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

          {view === 'executions' ? (
            <ExecutionsView
              executions={executions}
              jobsById={jobsById}
              onInspectExecution={setDrawerExecutionId}
              onCancelExecution={(id) => void handleCancelExecution(id)}
            />
          ) : null}

          {view === 'workers' ? <WorkersView workers={workers} /> : null}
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
        workers={workers}
        onClose={() => setDrawerExecutionId(null)}
        onCancelExecution={handleCancelExecution}
        onRefreshAll={() => void loadAllData(true)}
        toast={toast}
      />

      <ToastContainer toasts={toasts} onDismiss={dismiss} />
    </>
  );
}
