// Schedar v0.1 Embedded Web UI — Pure ES Module, zero external dependencies.

const TERMINAL_EXEC_STATUSES = new Set(['succeeded', 'failed', 'canceled', 'timed_out', 'skipped']);
const ACTIVE_EXEC_STATUSES = new Set(['pending', 'running', 'canceling']);
const TERMINAL_ATTEMPT_STATUSES = new Set(['succeeded', 'failed', 'timed_out', 'canceled', 'lost']);

const POLL_INTERVAL_MS = 5000;
const THEME_KEY = 'schedar_theme';
const NS_KEY = 'schedar_namespace';

const VIEW_TITLES = {
  overview: 'Overview',
  jobs: 'Jobs',
  executions: 'Executions',
  workers: 'Workers',
};

const state = {
  view: 'overview',
  namespace: localStorage.getItem(NS_KEY) || 'default',
  namespaces: [],
  stats: null,
  jobs: [],
  jobsById: new Map(),
  executions: [],
  workers: [],
  autoRefresh: true,
  pollTimer: null,
  lastUpdated: null,
  editingJobId: null,
  confirmAction: null,
  // Drawer & live logs
  drawerExecutionId: null,
  drawerDetail: null,
  selectedTaskId: null,
  selectedAttemptId: null,
  logLines: [],
  logSeenSeq: new Set(),
  logLastSeq: 0,
  logStreamFilter: 'all',
  logSource: null,
  logGeneration: 0,
};

// ---------------------------------------------------------------------------
// DOM helper utilities (XSS-safe by construction)
// ---------------------------------------------------------------------------

const $ = (id) => document.getElementById(id);

function el(tag, attrs = {}, ...children) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v === null || v === undefined || v === false) continue;
    if (k === 'class') node.className = v;
    else if (k === 'text') node.textContent = v;
    else if (k === 'title') node.title = v;
    else if (k.startsWith('on') && typeof v === 'function') {
      node.addEventListener(k.slice(2).toLowerCase(), v);
    } else if (k === 'dataset' && typeof v === 'object') {
      for (const [dk, dv] of Object.entries(v)) node.dataset[dk] = dv;
    } else if (v === true) {
      node.setAttribute(k, '');
    } else {
      node.setAttribute(k, String(v));
    }
  }
  for (const child of children) {
    if (child === null || child === undefined || child === false) continue;
    if (Array.isArray(child)) {
      for (const c of child) {
        if (c !== null && c !== undefined && c !== false) {
          node.append(c instanceof Node ? c : document.createTextNode(String(c)));
        }
      }
    } else {
      node.append(child instanceof Node ? child : document.createTextNode(String(child)));
    }
  }
  return node;
}

function trashIconSvg() {
  const ns = 'http://www.w3.org/2000/svg';
  const svg = document.createElementNS(ns, 'svg');
  svg.setAttribute('viewBox', '0 0 24 24');
  svg.setAttribute('width', '14');
  svg.setAttribute('height', '14');
  svg.setAttribute('fill', 'none');
  svg.setAttribute('stroke', 'currentColor');
  svg.setAttribute('stroke-width', '2');
  svg.setAttribute('stroke-linecap', 'round');
  svg.setAttribute('stroke-linejoin', 'round');
  for (const d of [
    'M3 6h18',
    'M8 6V4a1 1 0 0 1 1-1h6a1 1 0 0 1 1 1v2',
    'M19 6l-1 14a2 2 0 0 1-2 2H8a2 2 0 0 1-2-2L5 6',
    'M10 11v6',
    'M14 11v6',
  ]) {
    const p = document.createElementNS(ns, 'path');
    p.setAttribute('d', d);
    svg.appendChild(p);
  }
  return svg;
}

function clear(node) {
  while (node.firstChild) node.removeChild(node.firstChild);
}

// ---------------------------------------------------------------------------
// API Client
// ---------------------------------------------------------------------------

async function apiRequest(path, options = {}) {
  const url = path.startsWith('./') ? path : `./${path.replace(/^\/+/, '')}`;
  const headers = { ...(options.headers || {}) };
  if (options.body !== undefined && !headers['Content-Type']) {
    headers['Content-Type'] = 'application/json';
  }
  const res = await fetch(url, { ...options, headers });
  const text = await res.text();
  let data = null;
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = { raw: text };
    }
  }
  if (!res.ok) {
    const msg =
      (data && (data.error || data.message || data.detail)) ||
      `${res.status} ${res.statusText}`;
    const err = new Error(typeof msg === 'string' ? msg : JSON.stringify(msg));
    err.status = res.status;
    throw err;
  }
  return data;
}

const api = {
  stats: () => apiRequest('api/v1/stats'),
  namespaces: () => apiRequest('api/v1/namespaces'),
  listJobs: (ns) => apiRequest(`api/v1/jobs?namespace=${encodeURIComponent(ns)}`),
  createJob: (payload) =>
    apiRequest('api/v1/jobs', { method: 'POST', body: JSON.stringify(payload) }),
  updateJob: (id, payload) =>
    apiRequest(`api/v1/jobs/${encodeURIComponent(id)}`, {
      method: 'PUT',
      body: JSON.stringify(payload),
    }),
  deleteJob: (id) =>
    apiRequest(`api/v1/jobs/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  enableJob: (id) =>
    apiRequest(`api/v1/jobs/${encodeURIComponent(id)}/enable`, { method: 'POST' }),
  disableJob: (id) =>
    apiRequest(`api/v1/jobs/${encodeURIComponent(id)}/disable`, { method: 'POST' }),
  triggerJob: (id, params = {}) =>
    apiRequest(`api/v1/jobs/${encodeURIComponent(id)}/trigger`, {
      method: 'POST',
      body: JSON.stringify({ params }),
    }),
  listExecutions: (ns, limit = 50) =>
    apiRequest(
      `api/v1/executions?namespace=${encodeURIComponent(ns)}&limit=${encodeURIComponent(limit)}`
    ),
  getExecution: (id) => apiRequest(`api/v1/executions/${encodeURIComponent(id)}`),
  cancelExecution: (id) =>
    apiRequest(`api/v1/executions/${encodeURIComponent(id)}/cancel`, { method: 'POST' }),
  getAttemptLogs: (id, afterSeq = 0, limit = 500) =>
    apiRequest(
      `api/v1/attempts/${encodeURIComponent(id)}/logs?after_seq=${encodeURIComponent(afterSeq)}&limit=${encodeURIComponent(limit)}`
    ),
  listWorkers: () => apiRequest('api/v1/workers'),
};

// ---------------------------------------------------------------------------
// Formatting helpers
// ---------------------------------------------------------------------------

function parseTimestamp(value) {
  if (value === null || value === undefined || value === '') return null;
  if (typeof value === 'number') {
    const ms = value < 1e12 ? value * 1000 : value;
    const d = new Date(ms);
    return Number.isNaN(d.getTime()) ? null : d;
  }
  const d = new Date(value);
  return Number.isNaN(d.getTime()) ? null : d;
}

function formatDateTime(value) {
  const d = parseTimestamp(value);
  if (!d) return '—';
  const pad = (n) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

function formatRelative(value) {
  const d = parseTimestamp(value);
  if (!d) return '—';
  const diffSec = Math.round((d.getTime() - Date.now()) / 1000);
  const abs = Math.abs(diffSec);
  let text;
  if (abs < 5) return 'just now';
  if (abs < 60) text = `${abs}s`;
  else if (abs < 3600) text = `${Math.floor(abs / 60)}m`;
  else if (abs < 86400) text = `${Math.floor(abs / 3600)}h ${Math.floor((abs % 3600) / 60)}m`;
  else text = `${Math.floor(abs / 86400)}d`;
  return diffSec >= 0 ? `in ${text}` : `${text} ago`;
}

function formatDuration(start, end) {
  const s = parseTimestamp(start);
  if (!s) return '—';
  const e = parseTimestamp(end) || new Date();
  const ms = Math.max(0, e.getTime() - s.getTime());
  if (ms < 1000) return `${ms}ms`;
  if (ms < 60000) return `${(ms / 1000).toFixed(ms < 10000 ? 1 : 0)}s`;
  const min = Math.floor(ms / 60000);
  const sec = Math.floor((ms % 60000) / 1000);
  if (min < 60) return `${min}m ${sec}s`;
  const hr = Math.floor(min / 60);
  return `${hr}h ${min % 60}m`;
}

function formatBytes(bytes) {
  const n = Number(bytes || 0);
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / (1024 * 1024)).toFixed(2)} MB`;
}

function shortId(id) {
  if (!id) return '—';
  const s = String(id);
  return s.length > 13 ? `${s.slice(0, 8)}…${s.slice(-4)}` : s;
}

function normStatus(s) {
  return String(s || 'unknown').toLowerCase();
}

function statusBadge(status) {
  const s = normStatus(status);
  let cls = 'badge-muted';
  if (['succeeded', 'online', 'enabled'].includes(s)) cls = 'badge-success';
  else if (['failed', 'lost', 'offline'].includes(s)) cls = 'badge-danger';
  else if (['running', 'dispatched', 'pending'].includes(s)) cls = 'badge-warning';
  else if (['canceling', 'draining', 'retry_wait'].includes(s)) cls = 'badge-info';
  else if (['timed_out'].includes(s)) cls = 'badge-danger';
  else if (['canceled', 'skipped', 'blocked', 'disabled'].includes(s)) cls = 'badge-muted';
  return el(
    'span',
    { class: `badge ${cls} badge-${s}` },
    el('span', { class: 'badge-dot' }),
    s
  );
}

function toDatetimeLocalValue(isoOrMs) {
  const d = parseTimestamp(isoOrMs);
  if (!d) return '';
  const pad = (n) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

function parseJsonField(raw, label) {
  const trimmed = (raw || '').trim();
  if (!trimmed) return undefined;
  try {
    return JSON.parse(trimmed);
  } catch (err) {
    throw new Error(`Invalid JSON in ${label}: ${err.message}`);
  }
}

function execTargetLabel(exec) {
  if (exec.target_name) return exec.target_name;
  if (exec.job_name) return exec.job_name;
  const job = state.jobsById.get(exec.target_id);
  if (job) return job.name;
  return `${exec.target_kind || 'job'}:${shortId(exec.target_id)}`;
}

// ---------------------------------------------------------------------------
// Safe ANSI SGR parser -> DOM fragment (never uses innerHTML)
// ---------------------------------------------------------------------------

const ANSI_RE = /\x1b\[([0-9;]*)m/g;

function appendAnsiText(container, text) {
  const raw = String(text ?? '');
  if (!raw.includes('\x1b[')) {
    container.append(document.createTextNode(raw));
    return;
  }

  let fg = null;
  let bg = null;
  let bold = false;
  let dim = false;
  let italic = false;
  let underline = false;

  const emit = (chunk) => {
    if (!chunk) return;
    const classes = [];
    if (bold) classes.push('ansi-bold');
    if (dim) classes.push('ansi-dim');
    if (italic) classes.push('ansi-italic');
    if (underline) classes.push('ansi-underline');
    if (fg) classes.push(`ansi-fg-${fg}`);
    if (bg) classes.push(`ansi-bg-${bg}`);
    if (classes.length === 0) {
      container.append(document.createTextNode(chunk));
    } else {
      container.append(el('span', { class: classes.join(' '), text: chunk }));
    }
  };

  let lastIndex = 0;
  ANSI_RE.lastIndex = 0;
  let match;
  while ((match = ANSI_RE.exec(raw)) !== null) {
    if (match.index > lastIndex) {
      emit(raw.slice(lastIndex, match.index));
    }
    const codes = match[1] === '' ? [0] : match[1].split(';').map((n) => parseInt(n, 10));
    for (let i = 0; i < codes.length; i++) {
      const code = codes[i];
      if (code === 0) {
        fg = null; bg = null; bold = false; dim = false; italic = false; underline = false;
      } else if (code === 1) bold = true;
      else if (code === 2) dim = true;
      else if (code === 3) italic = true;
      else if (code === 4) underline = true;
      else if (code === 22) { bold = false; dim = false; }
      else if (code === 23) italic = false;
      else if (code === 24) underline = false;
      else if (code === 39) fg = null;
      else if (code === 49) bg = null;
      else if ((code >= 30 && code <= 37) || (code >= 90 && code <= 97)) fg = code;
      else if (code >= 40 && code <= 47) bg = code;
      else if (code === 38 || code === 48) {
        // Skip 256/truecolor sequences cleanly without printing garbage
        if (codes[i + 1] === 5) i += 2;
        else if (codes[i + 1] === 2) i += 4;
      }
    }
    lastIndex = ANSI_RE.lastIndex;
  }
  if (lastIndex < raw.length) {
    emit(raw.slice(lastIndex));
  }
}

function stripAnsi(text) {
  return String(text ?? '').replace(/\x1b\[[0-9;]*[A-Za-z]/g, '');
}

// ---------------------------------------------------------------------------
// Toasts & Error Banner
// ---------------------------------------------------------------------------

function toast(message, type = 'info', duration = 3800) {
  const container = $('toast-container');
  const node = el(
    'div',
    { class: `toast toast-${type}` },
    el('span', { text: message }),
    el('button', {
      type: 'button',
      class: 'btn-link',
      text: '×',
      'aria-label': 'Dismiss notification',
      onClick: () => node.remove(),
    })
  );
  container.append(node);
  setTimeout(() => node.remove(), duration);
}

function setBannerError(message) {
  const banner = $('error-banner');
  if (!message) {
    banner.hidden = true;
    return;
  }
  $('error-banner-text').textContent = message;
  banner.hidden = false;
}

function setConnState(ok, label) {
  const ind = $('conn-indicator');
  ind.dataset.state = ok ? 'ok' : 'err';
  $('conn-label').textContent = label;
}

// ---------------------------------------------------------------------------
// Theme
// ---------------------------------------------------------------------------

function applyTheme(theme) {
  const t = theme === 'light' ? 'light' : 'dark';
  document.documentElement.dataset.theme = t;
  localStorage.setItem(THEME_KEY, t);
}

function initTheme() {
  const saved = localStorage.getItem(THEME_KEY);
  applyTheme(saved || 'dark');
}

// ---------------------------------------------------------------------------
// Navigation
// ---------------------------------------------------------------------------

function setView(viewName, { pushHash = true } = {}) {
  const next = VIEW_TITLES[viewName] ? viewName : 'overview';
  state.view = next;
  $('page-title').textContent = VIEW_TITLES[next];
  document.querySelectorAll('.nav-item').forEach((btn) => {
    btn.classList.toggle('active', btn.dataset.view === next);
  });
  document.querySelectorAll('.view').forEach((sec) => {
    sec.classList.toggle('active', sec.id === `view-${next}`);
  });
  closeMobileSidebar();
  if (pushHash && location.hash !== `#${next}`) {
    history.replaceState(null, '', `#${next}`);
  }
  renderActiveView();
}

function closeMobileSidebar() {
  $('sidebar').classList.remove('open');
  $('sidebar-backdrop').hidden = true;
}

// ---------------------------------------------------------------------------
// Data Loading
// ---------------------------------------------------------------------------

async function loadAllData({ silent = false } = {}) {
  try {
    const [nsRes, statsRes, jobsRes, execsRes, workersRes] = await Promise.all([
      api.namespaces(),
      api.stats(),
      api.listJobs(state.namespace),
      api.listExecutions(state.namespace, 50),
      api.listWorkers(),
    ]);

    state.namespaces = Array.isArray(nsRes?.items) ? nsRes.items : [];
    state.stats = statsRes || null;
    state.jobs = Array.isArray(jobsRes?.items) ? jobsRes.items : [];
    state.jobsById = new Map(state.jobs.map((j) => [j.id, j]));
    state.executions = Array.isArray(execsRes?.items) ? execsRes.items : [];
    state.workers = Array.isArray(workersRes?.items) ? workersRes.items : [];

    // Ensure selected namespace exists if API returned a list
    if (
      state.namespaces.length > 0 &&
      !state.namespaces.some((n) => n.name === state.namespace)
    ) {
      state.namespace = state.namespaces[0].name;
      localStorage.setItem(NS_KEY, state.namespace);
    }

    state.lastUpdated = new Date();
    $('last-updated').textContent = `Synced ${formatDateTime(state.lastUpdated)}`;
    setConnState(true, 'Connected');
    setBannerError(null);

    renderNamespaceSelect();
    renderNavBadges();
    renderActiveView();

    // Keep open execution drawer refreshed while non-terminal
    if (
      state.drawerExecutionId &&
      state.drawerDetail?.execution &&
      !TERMINAL_EXEC_STATUSES.has(normStatus(state.drawerDetail.execution.status))
    ) {
      refreshDrawerExecution(state.drawerExecutionId, { quiet: true });
    }
  } catch (err) {
    setConnState(false, 'API unreachable');
    if (!silent) {
      setBannerError(`Failed to sync with Schedar API: ${err.message}`);
    }
  }
}

function renderNamespaceSelect() {
  const select = $('namespace-select');
  const names =
    state.namespaces.length > 0
      ? state.namespaces.map((n) => n.name)
      : [state.namespace];
  const currentOptions = Array.from(select.options).map((o) => o.value);
  if (
    currentOptions.length !== names.length ||
    currentOptions.some((v, i) => v !== names[i])
  ) {
    clear(select);
    for (const name of names) {
      select.append(el('option', { value: name, text: name }));
    }
  }
  select.value = state.namespace;
  $('overview-ns-label').textContent = state.namespace;
}

function renderNavBadges() {
  $('nav-jobs-count').textContent = String(state.jobs.length);
  const running =
    state.stats?.executions_running ??
    state.executions.filter((e) => ACTIVE_EXEC_STATUSES.has(normStatus(e.status))).length;
  const runBadge = $('nav-running-count');
  runBadge.textContent = String(running);
  runBadge.hidden = running <= 0;

  const onlineWorkers =
    state.stats?.workers_online ??
    state.workers.filter((w) => normStatus(w.status) === 'online').length;
  $('nav-workers-count').textContent = String(onlineWorkers);
}

function renderActiveView() {
  if (state.view === 'overview') renderOverview();
  else if (state.view === 'jobs') renderJobs();
  else if (state.view === 'executions') renderExecutions();
  else if (state.view === 'workers') renderWorkers();
}

// ---------------------------------------------------------------------------
// Overview View
// ---------------------------------------------------------------------------

function renderOverview() {
  const st = state.stats || {};
  $('kpi-jobs-total').textContent = st.jobs_total ?? state.jobs.length;
  $('kpi-jobs-enabled').textContent =
    st.jobs_enabled ?? state.jobs.filter((j) => j.enabled).length;
  $('kpi-namespaces').textContent = st.namespaces ?? Math.max(1, state.namespaces.length);

  const onlineWorkers = state.workers.filter((w) => normStatus(w.status) === 'online');
  const usedSlots = onlineWorkers.reduce((s, w) => s + Number(w.used_slots || 0), 0);
  const maxSlots = onlineWorkers.reduce((s, w) => s + Number(w.max_slots || 0), 0);
  $('kpi-workers-online').textContent = st.workers_online ?? onlineWorkers.length;
  $('kpi-workers-slots').textContent = `${usedSlots} / ${maxSlots} slots in use`;

  $('kpi-exec-running').textContent =
    st.executions_running ??
    state.executions.filter((e) => ACTIVE_EXEC_STATUSES.has(normStatus(e.status))).length;

  const last24 = st.executions_last_24h || {};
  const succ = Number(last24.succeeded || 0);
  const fail = Number(last24.failed || 0);
  const canc = Number(last24.canceled || 0);
  $('kpi-24h-succeeded').textContent = succ;
  $('kpi-24h-failed').textContent = fail;
  $('kpi-24h-canceled').textContent = canc;

  const total24 = succ + fail + canc;
  const bar = $('kpi-24h-bar');
  const segs = bar.querySelectorAll('.ratio-seg');
  if (total24 > 0) {
    segs[0].style.width = `${(succ / total24) * 100}%`;
    segs[1].style.width = `${(fail / total24) * 100}%`;
    segs[2].style.width = `${(canc / total24) * 100}%`;
  } else {
    segs[0].style.width = '0%';
    segs[1].style.width = '0%';
    segs[2].style.width = '0%';
  }

  const tbody = $('overview-exec-tbody');
  clear(tbody);
  const recent = state.executions.slice(0, 10);
  if (recent.length === 0) {
    tbody.append(
      el(
        'tr',
        {},
        el('td', {
          colspan: 7,
          class: 'empty-cell',
          text: 'No executions yet. Create a job or trigger one manually.',
        })
      )
    );
    return;
  }

  for (const exec of recent) {
    const active = ACTIVE_EXEC_STATUSES.has(normStatus(exec.status));
    tbody.append(
      el(
        'tr',
        {
          class: 'row-clickable',
          onClick: () => openExecutionDrawer(exec.id),
        },
        el('td', { class: 'mono', title: exec.id, text: shortId(exec.id) }),
        el(
          'td',
          {},
          el('div', { class: 'cell-primary', text: execTargetLabel(exec) }),
          exec.error_message
            ? el('div', { class: 'cell-sub text-danger', text: exec.error_message })
            : null
        ),
        el('td', {}, el('span', { class: 'tag', text: exec.trigger_kind || 'manual' })),
        el('td', {}, statusBadge(exec.status)),
        el('td', {
          title: formatDateTime(exec.started_at || exec.created_at),
          text: formatRelative(exec.started_at || exec.created_at),
        }),
        el('td', { class: 'mono', text: formatDuration(exec.started_at, exec.finished_at) }),
        el(
          'td',
          { class: 'col-actions', onClick: (ev) => ev.stopPropagation() },
          el(
            'div',
            { class: 'actions-cell' },
            active && normStatus(exec.status) !== 'canceling'
              ? el('button', {
                  type: 'button',
                  class: 'btn btn-danger btn-xs',
                  text: 'Cancel',
                  onClick: () => handleCancelExecution(exec.id),
                })
              : null,
            el('button', {
              type: 'button',
              class: 'btn btn-ghost btn-xs',
              text: 'Logs',
              onClick: () => openExecutionDrawer(exec.id),
            })
          )
        )
      )
    );
  }
}

// ---------------------------------------------------------------------------
// Jobs View
// ---------------------------------------------------------------------------

function renderJobs() {
  const query = $('jobs-search').value.trim().toLowerCase();
  const statusFilter = $('jobs-filter-status').value;
  const execFilter = $('jobs-filter-executor').value;

  const filtered = state.jobs.filter((job) => {
    if (statusFilter === 'enabled' && !job.enabled) return false;
    if (statusFilter === 'disabled' && job.enabled) return false;
    if (execFilter !== 'all' && normStatus(job.executor_type) !== execFilter) return false;
    if (query) {
      const haystack = [
        job.name,
        job.description,
        job.cron_expr,
        job.target_group,
        ...(Array.isArray(job.target_tags) ? job.target_tags : []),
      ]
        .filter(Boolean)
        .join(' ')
        .toLowerCase();
      if (!haystack.includes(query)) return false;
    }
    return true;
  });

  const tbody = $('jobs-tbody');
  clear(tbody);
  if (filtered.length === 0) {
    tbody.append(
      el(
        'tr',
        {},
        el('td', {
          colspan: 7,
          class: 'empty-cell',
          text:
            state.jobs.length === 0
              ? 'No jobs in this namespace. Click "Create Job" to get started.'
              : 'No jobs match your current filters.',
        })
      )
    );
    return;
  }

  for (const job of filtered) {
    const schedText =
      job.schedule_kind === 'cron'
        ? job.cron_expr || '—'
        : job.schedule_kind === 'once'
          ? formatDateTime(job.run_at)
          : 'manual only';

    const tags = Array.isArray(job.target_tags) ? job.target_tags : [];

    tbody.append(
      el(
        'tr',
        {},
        el(
          'td',
          {},
          el('div', { class: 'cell-primary', text: job.name }),
          job.description
            ? el('div', { class: 'cell-sub', title: job.description, text: job.description })
            : null
        ),
        el(
          'td',
          {},
          el('div', { class: job.schedule_kind === 'cron' ? 'mono' : '', text: schedText }),
          el('div', {
            class: 'cell-sub',
            text: `${job.schedule_kind || 'none'} · ${job.timezone || 'UTC'} · ${job.concurrency_policy || 'allow'}`,
          })
        ),
        el(
          'td',
          { title: formatDateTime(job.next_fire_at) },
          job.enabled && job.next_fire_at
            ? el('div', {}, el('div', { text: formatRelative(job.next_fire_at) }), el('div', { class: 'cell-sub mono', text: formatDateTime(job.next_fire_at) }))
            : el('span', { class: 'muted-text', text: '—' })
        ),
        el(
          'td',
          {},
          el('span', {
            class: `badge ${normStatus(job.executor_type) === 'http' ? 'badge-info' : 'badge-accent'}`,
            text: job.executor_type || 'shell',
          })
        ),
        el(
          'td',
          {},
          el('div', { class: 'mono', text: job.target_group || 'default' }),
          tags.length > 0
            ? el(
                'div',
                { class: 'tag-list', style: 'margin-top:4px' },
                tags.map((t) => el('span', { class: 'tag', text: t }))
              )
            : null
        ),
        el(
          'td',
          {},
          el(
            'label',
            { class: 'switch', title: job.enabled ? 'Disable job' : 'Enable job' },
            el('input', {
              type: 'checkbox',
              checked: Boolean(job.enabled),
              onChange: (ev) => handleToggleJob(job, ev.target),
            }),
            el('span', { class: 'switch-track' }),
            el('span', { class: 'switch-label', text: job.enabled ? 'Enabled' : 'Disabled' })
          )
        ),
        el(
          'td',
          { class: 'col-actions' },
          el(
            'div',
            { class: 'actions-cell' },
            el('button', {
              type: 'button',
              class: 'btn btn-primary btn-xs',
              text: 'Run Now',
              onClick: () => handleTriggerJob(job),
            }),
            el('button', {
              type: 'button',
              class: 'btn btn-ghost btn-xs',
              text: 'Edit',
              onClick: () => openJobModal(job),
            }),
            el(
              'button',
              {
                type: 'button',
                class: 'icon-btn icon-btn-inline danger',
                title: `Delete ${job.name}`,
                'aria-label': `Delete ${job.name}`,
                onClick: () => confirmDeleteJob(job),
              },
              trashIconSvg()
            )
          )
        )
      )
    );
  }
}

async function handleToggleJob(job, checkbox) {
  const enable = checkbox.checked;
  checkbox.disabled = true;
  try {
    if (enable) await api.enableJob(job.id);
    else await api.disableJob(job.id);
    toast(`Job "${job.name}" ${enable ? 'enabled' : 'disabled'}`, 'success');
    await loadAllData({ silent: true });
  } catch (err) {
    checkbox.checked = !enable;
    toast(`Failed to update job: ${err.message}`, 'error');
  } finally {
    checkbox.disabled = false;
  }
}

async function handleTriggerJob(job) {
  try {
    const exec = await api.triggerJob(job.id, {});
    toast(`Triggered "${job.name}"`, 'success');
    await loadAllData({ silent: true });
    if (exec?.id) {
      openExecutionDrawer(exec.id);
    }
  } catch (err) {
    toast(`Failed to trigger "${job.name}": ${err.message}`, 'error');
  }
}

function confirmDeleteJob(job) {
  state.confirmAction = async () => {
    await api.deleteJob(job.id);
    toast(`Deleted job "${job.name}"`, 'success');
    await loadAllData({ silent: true });
  };
  $('confirm-title').textContent = 'Delete Job';
  $('confirm-message').textContent = `Delete job "${job.name}"? Scheduled fires will stop immediately.`;
  $('confirm-modal').hidden = false;
}

// ---------------------------------------------------------------------------
// Job Create / Edit Modal
// ---------------------------------------------------------------------------

function syncScheduleFields() {
  const kind = $('job-schedule-kind').value;
  $('schedule-cron-fields').hidden = kind !== 'cron';
  $('schedule-once-fields').hidden = kind !== 'once';
}

function syncExecutorFields() {
  const rawMode = $('job-raw-config-toggle').checked;
  const type = $('job-executor-type').value;
  $('exec-raw-fields').hidden = !rawMode;
  $('exec-shell-fields').hidden = rawMode || type !== 'shell';
  $('exec-http-fields').hidden = rawMode || type !== 'http';
}

function buildExecutorConfigFromStructured() {
  const type = $('job-executor-type').value;
  if (type === 'shell') {
    const command = $('shell-command').value.trim();
    if (!command) throw new Error('Shell command is required.');
    const argsRaw = $('shell-args').value;
    const args = argsRaw
      ? argsRaw
          .split('\n')
          .map((l) => l.trimEnd())
          .filter((l) => l.length > 0)
      : [];
    const cfg = { command };
    if (args.length > 0) cfg.args = args;
    const wd = $('shell-working-dir').value.trim();
    if (wd) cfg.working_dir = wd;
    const env = parseJsonField($('shell-env').value, 'Environment JSON');
    if (env && typeof env === 'object') cfg.env = env;
    return cfg;
  }

  const url = $('http-url').value.trim();
  if (!url) throw new Error('HTTP URL is required.');
  const cfg = {
    method: $('http-method').value,
    url,
  };
  const headers = parseJsonField($('http-headers').value, 'Headers JSON');
  if (headers && typeof headers === 'object') cfg.headers = headers;
  const body = $('http-body').value.trim();
  if (body) cfg.body = body;
  return cfg;
}

function populateExecutorFields(type, configObj) {
  const cfg = configObj && typeof configObj === 'object' ? configObj : {};
  $('job-executor-config-raw').value = JSON.stringify(cfg, null, 2);

  if (type === 'http') {
    $('http-method').value = (cfg.method || 'POST').toUpperCase();
    $('http-url').value = cfg.url || '';
    $('http-headers').value = cfg.headers ? JSON.stringify(cfg.headers, null, 2) : '';
    $('http-body').value =
      typeof cfg.body === 'string'
        ? cfg.body
        : cfg.body
          ? JSON.stringify(cfg.body, null, 2)
          : '';
    $('shell-command').value = '';
    $('shell-args').value = '';
    $('shell-working-dir').value = '';
    $('shell-env').value = '';
  } else {
    $('shell-command').value = cfg.command || '';
    $('shell-args').value = Array.isArray(cfg.args) ? cfg.args.join('\n') : '';
    $('shell-working-dir').value = cfg.working_dir || '';
    $('shell-env').value = cfg.env ? JSON.stringify(cfg.env, null, 2) : '';
    $('http-method').value = 'POST';
    $('http-url').value = '';
    $('http-headers').value = '';
    $('http-body').value = '';
  }
}

function openJobModal(job = null) {
  state.editingJobId = job ? job.id : null;
  $('job-form-error').hidden = true;
  $('job-modal-title').textContent = job ? `Edit Job — ${job.name}` : 'Create Job';
  $('btn-job-submit').textContent = job ? 'Update Job' : 'Create Job';

  $('job-name').value = job ? job.name || '' : '';
  $('job-namespace').value = state.namespace;
  $('job-description').value = job ? job.description || '' : '';
  $('job-schedule-kind').value = job ? job.schedule_kind || 'cron' : 'cron';
  $('job-cron-expr').value = job ? job.cron_expr || '' : '*/5 * * * *';
  $('job-timezone').value = job ? job.timezone || 'UTC' : 'UTC';
  $('job-run-at').value = job?.run_at ? toDatetimeLocalValue(job.run_at) : '';
  $('job-concurrency').value = job ? job.concurrency_policy || 'allow' : 'allow';
  $('job-executor-type').value = job ? job.executor_type || 'shell' : 'shell';
  $('job-target-group').value = job ? job.target_group || 'default' : 'default';
  $('job-target-tags').value =
    job && Array.isArray(job.target_tags) ? job.target_tags.join(', ') : '';
  $('job-timeout-ms').value = job ? job.timeout_ms ?? 300000 : 300000;
  $('job-max-attempts').value = job ? job.max_attempts ?? 1 : 1;
  $('job-retry-backoff-ms').value = job ? job.retry_backoff_ms ?? 10000 : 10000;
  $('job-enabled').checked = job ? Boolean(job.enabled) : true;

  $('job-raw-config-toggle').checked = false;
  populateExecutorFields(
    $('job-executor-type').value,
    job ? job.executor_config || {} : { command: '/bin/sh', args: ['-c', 'echo "hello schedar"'] }
  );

  syncScheduleFields();
  syncExecutorFields();
  $('job-modal').hidden = false;
  $('job-name').focus();
}

function closeJobModal() {
  $('job-modal').hidden = true;
  state.editingJobId = null;
}

async function handleJobFormSubmit(ev) {
  ev.preventDefault();
  const errBox = $('job-form-error');
  errBox.hidden = true;

  try {
    const name = $('job-name').value.trim();
    if (!name) throw new Error('Job name is required.');

    const scheduleKind = $('job-schedule-kind').value;
    let cronExpr = null;
    let runAt = null;
    if (scheduleKind === 'cron') {
      cronExpr = $('job-cron-expr').value.trim();
      if (!cronExpr) throw new Error('Cron expression is required for cron schedules.');
    } else if (scheduleKind === 'once') {
      const localVal = $('job-run-at').value;
      if (!localVal) throw new Error('Run At timestamp is required for once schedules.');
      const parsed = new Date(localVal);
      if (Number.isNaN(parsed.getTime())) throw new Error('Invalid Run At timestamp.');
      runAt = parsed.toISOString();
    }

    let executorConfig;
    if ($('job-raw-config-toggle').checked) {
      executorConfig = parseJsonField($('job-executor-config-raw').value, 'executor_config');
      if (!executorConfig || typeof executorConfig !== 'object' || Array.isArray(executorConfig)) {
        throw new Error('executor_config must be a JSON object.');
      }
    } else {
      executorConfig = buildExecutorConfigFromStructured();
    }

    const tags = $('job-target-tags')
      .value.split(',')
      .map((s) => s.trim())
      .filter(Boolean);

    const payload = {
      namespace: state.namespace,
      name,
      description: $('job-description').value.trim(),
      enabled: $('job-enabled').checked,
      schedule_kind: scheduleKind,
      cron_expr: cronExpr,
      timezone: $('job-timezone').value.trim() || 'UTC',
      run_at: runAt,
      concurrency_policy: $('job-concurrency').value,
      executor_type: $('job-executor-type').value,
      executor_config: executorConfig,
      target_group: $('job-target-group').value.trim() || 'default',
      target_tags: tags,
      timeout_ms: Math.max(1000, parseInt($('job-timeout-ms').value, 10) || 300000),
      max_attempts: Math.max(1, parseInt($('job-max-attempts').value, 10) || 1),
      retry_backoff_ms: Math.max(0, parseInt($('job-retry-backoff-ms').value, 10) || 0),
    };

    const btn = $('btn-job-submit');
    btn.disabled = true;
    try {
      if (state.editingJobId) {
        await api.updateJob(state.editingJobId, payload);
        toast(`Updated job "${name}"`, 'success');
      } else {
        await api.createJob(payload);
        toast(`Created job "${name}"`, 'success');
      }
      closeJobModal();
      await loadAllData({ silent: true });
    } finally {
      btn.disabled = false;
    }
  } catch (err) {
    errBox.textContent = err.message;
    errBox.hidden = false;
  }
}

// ---------------------------------------------------------------------------
// Executions View
// ---------------------------------------------------------------------------

function renderExecutions() {
  const query = $('execs-search').value.trim().toLowerCase();
  const statusFilter = $('execs-filter-status').value;
  const triggerFilter = $('execs-filter-trigger').value;

  const filtered = state.executions.filter((exec) => {
    if (statusFilter !== 'all' && normStatus(exec.status) !== statusFilter) return false;
    if (triggerFilter !== 'all' && normStatus(exec.trigger_kind) !== triggerFilter) return false;
    if (query) {
      const hay = [exec.id, execTargetLabel(exec), exec.error_message, exec.trigger_kind]
        .filter(Boolean)
        .join(' ')
        .toLowerCase();
      if (!hay.includes(query)) return false;
    }
    return true;
  });

  $('execs-count-label').textContent = `${filtered.length} execution${filtered.length === 1 ? '' : 's'}`;

  const tbody = $('execs-tbody');
  clear(tbody);
  if (filtered.length === 0) {
    tbody.append(
      el(
        'tr',
        {},
        el('td', {
          colspan: 8,
          class: 'empty-cell',
          text:
            state.executions.length === 0
              ? 'No executions recorded yet.'
              : 'No executions match the current filters.',
        })
      )
    );
    return;
  }

  for (const exec of filtered) {
    const active = ACTIVE_EXEC_STATUSES.has(normStatus(exec.status));
    tbody.append(
      el(
        'tr',
        { class: 'row-clickable', onClick: () => openExecutionDrawer(exec.id) },
        el('td', { class: 'mono', title: exec.id, text: shortId(exec.id) }),
        el(
          'td',
          {},
          el('div', { class: 'cell-primary', text: execTargetLabel(exec) }),
          exec.error_message
            ? el('div', { class: 'cell-sub text-danger', title: exec.error_message, text: exec.error_message })
            : null
        ),
        el('td', {}, el('span', { class: 'tag', text: exec.trigger_kind || 'manual' })),
        el('td', {}, statusBadge(exec.status)),
        el('td', {
          title: formatDateTime(exec.scheduled_time),
          text: exec.scheduled_time ? formatRelative(exec.scheduled_time) : '—',
        }),
        el('td', {
          title: formatDateTime(exec.started_at || exec.created_at),
          text: formatDateTime(exec.started_at || exec.created_at),
        }),
        el('td', { class: 'mono', text: formatDuration(exec.started_at, exec.finished_at) }),
        el(
          'td',
          { class: 'col-actions', onClick: (ev) => ev.stopPropagation() },
          el(
            'div',
            { class: 'actions-cell' },
            active && normStatus(exec.status) !== 'canceling'
              ? el('button', {
                  type: 'button',
                  class: 'btn btn-danger btn-xs',
                  text: 'Cancel',
                  onClick: () => handleCancelExecution(exec.id),
                })
              : null,
            el('button', {
              type: 'button',
              class: 'btn btn-ghost btn-xs',
              text: 'Inspect',
              onClick: () => openExecutionDrawer(exec.id),
            })
          )
        )
      )
    );
  }
}

async function handleCancelExecution(execId) {
  try {
    await api.cancelExecution(execId);
    toast(`Cancellation requested for ${shortId(execId)}`, 'info');
    await loadAllData({ silent: true });
    if (state.drawerExecutionId === execId) {
      await refreshDrawerExecution(execId, { quiet: true });
    }
  } catch (err) {
    toast(`Failed to cancel execution: ${err.message}`, 'error');
  }
}

// ---------------------------------------------------------------------------
// Execution Detail Drawer & Live Log Stream (SSE)
// ---------------------------------------------------------------------------

async function openExecutionDrawer(execId) {
  closeLogStream();
  state.drawerExecutionId = execId;
  state.drawerDetail = null;
  state.selectedTaskId = null;
  state.selectedAttemptId = null;
  resetLogConsole('Loading execution details…');

  $('exec-drawer').hidden = false;
  $('exec-drawer-backdrop').hidden = false;
  $('drawer-exec-id').textContent = execId;
  $('drawer-title').textContent = 'Execution';
  clear($('drawer-status-badge'));
  $('btn-drawer-cancel-exec').hidden = true;

  await refreshDrawerExecution(execId, { quiet: false });
}

function closeExecutionDrawer() {
  closeLogStream();
  state.drawerExecutionId = null;
  state.drawerDetail = null;
  state.selectedTaskId = null;
  state.selectedAttemptId = null;
  $('exec-drawer').hidden = true;
  $('exec-drawer-backdrop').hidden = true;
}

async function refreshDrawerExecution(execId, { quiet = false } = {}) {
  try {
    const detail = await api.getExecution(execId);
    if (state.drawerExecutionId !== execId) return;

    state.drawerDetail = detail;
    const exec = detail.execution || {};
    const tasks = Array.isArray(detail.tasks) ? detail.tasks : [];
    const attempts = Array.isArray(detail.attempts) ? detail.attempts : [];

    $('drawer-title').textContent = execTargetLabel(exec);
    $('drawer-exec-id').textContent = exec.id || execId;

    const statusSlot = $('drawer-status-badge');
    clear(statusSlot);
    statusSlot.append(statusBadge(exec.status));

    const canCancel =
      ACTIVE_EXEC_STATUSES.has(normStatus(exec.status)) &&
      normStatus(exec.status) !== 'canceling';
    $('btn-drawer-cancel-exec').hidden = !canCancel;

    // Metadata boxes
    const metaGrid = $('drawer-meta-grid');
    clear(metaGrid);
    const metaItems = [
      ['Trigger', exec.trigger_kind || '—'],
      ['Scheduled', formatDateTime(exec.scheduled_time)],
      ['Started', formatDateTime(exec.started_at || exec.created_at)],
      ['Duration', formatDuration(exec.started_at, exec.finished_at)],
    ];
    for (const [label, val] of metaItems) {
      metaGrid.append(
        el(
          'div',
          { class: 'meta-box' },
          el('div', { class: 'meta-label', text: label }),
          el('div', { class: 'meta-val mono', text: val })
        )
      );
    }

    const errBox = $('drawer-exec-error');
    if (exec.error_message) {
      errBox.textContent = exec.error_message;
      errBox.hidden = false;
    } else {
      errBox.hidden = true;
    }

    // Default task selection
    if (!state.selectedTaskId || !tasks.some((t) => t.id === state.selectedTaskId)) {
      state.selectedTaskId = tasks[0]?.id || null;
    }

    renderDrawerTasks(tasks, attempts);

    const taskAttempts = attempts
      .filter((a) => !state.selectedTaskId || a.task_instance_id === state.selectedTaskId)
      .sort((a, b) => Number(b.attempt_no || 0) - Number(a.attempt_no || 0));

    const prevAttemptId = state.selectedAttemptId;
    if (!state.selectedAttemptId || !taskAttempts.some((a) => a.id === state.selectedAttemptId)) {
      state.selectedAttemptId = taskAttempts[0]?.id || null;
    }

    renderDrawerAttempts(taskAttempts);

    if (state.selectedAttemptId && state.selectedAttemptId !== prevAttemptId) {
      await loadAndStreamAttemptLogs(state.selectedAttemptId);
    } else if (!state.selectedAttemptId && !quiet) {
      closeLogStream();
      resetLogConsole('No task attempts have started yet.');
    }
  } catch (err) {
    if (!quiet) {
      toast(`Failed to load execution: ${err.message}`, 'error');
      resetLogConsole(`Error loading execution: ${err.message}`);
    }
  }
}

function renderDrawerTasks(tasks, attempts) {
  $('drawer-tasks-count').textContent = `${tasks.length} task${tasks.length === 1 ? '' : 's'}`;
  const list = $('drawer-tasks-list');
  clear(list);
  if (tasks.length === 0) {
    list.append(el('div', { class: 'muted-text', text: 'No task instances yet.' }));
    return;
  }

  for (const task of tasks) {
    const taskAttemptCount = attempts.filter((a) => a.task_instance_id === task.id).length;
    const isSelected = task.id === state.selectedTaskId;
    list.append(
      el(
        'div',
        {
          class: `task-card${isSelected ? ' selected' : ''}`,
          onClick: () => {
            state.selectedTaskId = task.id;
            const filtered = attempts
              .filter((a) => a.task_instance_id === task.id)
              .sort((a, b) => Number(b.attempt_no || 0) - Number(a.attempt_no || 0));
            state.selectedAttemptId = filtered[0]?.id || null;
            renderDrawerTasks(tasks, attempts);
            renderDrawerAttempts(filtered);
            if (state.selectedAttemptId) loadAndStreamAttemptLogs(state.selectedAttemptId);
            else {
              closeLogStream();
              resetLogConsole('No attempts for this task yet.');
            }
          },
        },
        el(
          'div',
          { class: 'task-card-top' },
          el(
            'div',
            { class: 'task-card-title' },
            `${task.node_key || 'main'}`,
            task.task_role && task.task_role !== 'normal'
              ? el('span', { class: 'tag', style: 'margin-left:6px', text: task.task_role })
              : null
          ),
          statusBadge(task.status)
        ),
        el(
          'div',
          { class: 'task-card-sub' },
          el('span', { text: `Executor: ${task.executor_type || '—'}` }),
          el('span', { text: `Group: ${task.target_group || 'default'}` }),
          el('span', { text: `Attempts: ${task.attempt_count ?? taskAttemptCount}/${task.max_attempts ?? 1}` }),
          el('span', { text: `Duration: ${formatDuration(task.started_at, task.finished_at)}` })
        ),
        task.error_message
          ? el('div', { class: 'cell-sub text-danger', style: 'max-width:none;margin-top:4px', text: `${task.error_code ? `[${task.error_code}] ` : ''}${task.error_message}` })
          : null
      )
    );
  }
}

function renderDrawerAttempts(attempts) {
  $('drawer-attempts-count').textContent = `${attempts.length} attempt${attempts.length === 1 ? '' : 's'}`;
  const tabs = $('drawer-attempt-tabs');
  const detail = $('drawer-attempt-detail');
  clear(tabs);
  clear(detail);

  if (attempts.length === 0) {
    detail.hidden = true;
    return;
  }

  for (const att of attempts) {
    const active = att.id === state.selectedAttemptId;
    tabs.append(
      el(
        'button',
        {
          type: 'button',
          class: `attempt-tab${active ? ' active' : ''}`,
          onClick: () => {
            if (state.selectedAttemptId === att.id) return;
            state.selectedAttemptId = att.id;
            renderDrawerAttempts(attempts);
            loadAndStreamAttemptLogs(att.id);
          },
        },
        `#${att.attempt_no ?? 1}`,
        statusBadge(att.status)
      )
    );
  }

  const sel = attempts.find((a) => a.id === state.selectedAttemptId) || attempts[0];
  detail.hidden = false;
  const workerObj = state.workers.find((w) => w.id === sel.worker_id);
  const workerLabel = workerObj ? workerObj.worker_key : shortId(sel.worker_id);

  detail.append(
    el('span', {}, el('span', { class: 'muted-text', text: 'Worker: ' }), el('code', { class: 'mono', text: workerLabel })),
    el('span', {}, el('span', { class: 'muted-text', text: 'Exit Code: ' }), el('code', { class: 'mono', text: sel.exit_code !== null && sel.exit_code !== undefined ? String(sel.exit_code) : '—' })),
    el('span', {}, el('span', { class: 'muted-text', text: 'Duration: ' }), el('span', { class: 'mono', text: formatDuration(sel.started_at || sel.dispatched_at, sel.finished_at) })),
    el('span', {}, el('span', { class: 'muted-text', text: 'Log Size: ' }), el('span', { class: 'mono', text: `${formatBytes(sel.log_bytes)}${sel.log_truncated ? ' (truncated)' : ''}` }))
  );

  if (sel.error_message) {
    detail.append(
      el('div', {
        class: 'text-danger',
        style: 'width:100%;word-break:break-word',
        text: `${sel.error_code ? `[${sel.error_code}] ` : ''}${sel.error_message}`,
      })
    );
  }
}

function setSseState(mode, text) {
  const pill = $('sse-status');
  pill.dataset.state = mode;
  $('sse-status-text').textContent = text;
}

function closeLogStream() {
  state.logGeneration += 1;
  if (state.logSource) {
    try {
      state.logSource.close();
    } catch {
      // ignore
    }
    state.logSource = null;
  }
  setSseState('idle', 'Idle');
}

function resetLogConsole(placeholderText = 'No logs yet.') {
  state.logLines = [];
  state.logSeenSeq.clear();
  state.logLastSeq = 0;
  const consoleEl = $('log-console');
  clear(consoleEl);
  consoleEl.append(el('div', { class: 'log-placeholder', text: placeholderText }));
  $('btn-jump-bottom').hidden = true;
}

function buildLogLineElement(chunk) {
  const stream = ['stdout', 'stderr', 'system'].includes(chunk.stream)
    ? chunk.stream
    : 'stdout';
  const textNode = el('span', { class: 'log-text' });
  appendAnsiText(textNode, chunk.text ?? '');
  return el(
    'div',
    {
      class: 'log-line',
      title: chunk.ts ? formatDateTime(chunk.ts) : '',
      dataset: { stream },
    },
    el('span', { class: 'log-seq', text: String(chunk.seq ?? '') }),
    el('span', { class: `log-stream-badge stream-${stream}`, text: stream }),
    textNode
  );
}

function appendLogChunk(chunk) {
  const seq = Number(chunk.seq);
  if (Number.isFinite(seq)) {
    if (state.logSeenSeq.has(seq)) return;
    state.logSeenSeq.add(seq);
    if (seq > state.logLastSeq) state.logLastSeq = seq;
  }
  const normalized = {
    seq: Number.isFinite(seq) ? seq : state.logLines.length + 1,
    stream: chunk.stream || 'stdout',
    ts: chunk.ts || null,
    text: String(chunk.text ?? ''),
  };
  state.logLines.push(normalized);

  const consoleEl = $('log-console');
  const placeholder = consoleEl.querySelector('.log-placeholder');
  if (placeholder) placeholder.remove();

  if (state.logStreamFilter === 'all' || state.logStreamFilter === normalized.stream) {
    consoleEl.append(buildLogLineElement(normalized));
    if ($('log-autoscroll').checked) {
      consoleEl.scrollTop = consoleEl.scrollHeight;
    } else {
      $('btn-jump-bottom').hidden = false;
    }
  }
}

function rerenderLogConsole() {
  const consoleEl = $('log-console');
  clear(consoleEl);
  const visible =
    state.logStreamFilter === 'all'
      ? state.logLines
      : state.logLines.filter((l) => l.stream === state.logStreamFilter);
  if (visible.length === 0) {
    consoleEl.append(
      el('div', {
        class: 'log-placeholder',
        text:
          state.logLines.length === 0
            ? 'Waiting for log output…'
            : `No ${state.logStreamFilter} lines.`,
      })
    );
    return;
  }
  const frag = document.createDocumentFragment();
  for (const line of visible) {
    frag.append(buildLogLineElement(line));
  }
  consoleEl.append(frag);
  if ($('log-autoscroll').checked) {
    consoleEl.scrollTop = consoleEl.scrollHeight;
  }
}

async function loadAndStreamAttemptLogs(attemptId) {
  closeLogStream();
  const gen = state.logGeneration;
  resetLogConsole('Loading logs…');
  setSseState('connecting', 'Loading');

  const attemptObj = (state.drawerDetail?.attempts || []).find((a) => a.id === attemptId);
  const isTerminal = attemptObj && TERMINAL_ATTEMPT_STATUSES.has(normStatus(attemptObj.status));

  try {
    const res = await api.getAttemptLogs(attemptId, 0, 500);
    if (gen !== state.logGeneration) return;
    const items = Array.isArray(res?.items) ? res.items : [];
    const consoleEl = $('log-console');
    clear(consoleEl);
    if (items.length === 0) {
      consoleEl.append(
        el('div', {
          class: 'log-placeholder',
          text: isTerminal ? 'No log output recorded for this attempt.' : 'Waiting for log output…',
        })
      );
    } else {
      for (const item of items) {
        appendLogChunk(item);
      }
    }
  } catch (err) {
    if (gen !== state.logGeneration) return;
    resetLogConsole(`Failed to fetch logs: ${err.message}`);
    setSseState('error', 'Error');
    return;
  }

  if (isTerminal) {
    setSseState('idle', `Done (${normStatus(attemptObj.status)})`);
    return;
  }

  // Open SSE stream starting after the highest fetched sequence
  const streamUrl = `./api/v1/attempts/${encodeURIComponent(attemptId)}/logs/stream?after_seq=${encodeURIComponent(state.logLastSeq)}`;
  setSseState('connecting', 'Streaming…');
  const source = new EventSource(streamUrl);
  state.logSource = source;

  source.addEventListener('open', () => {
    if (gen !== state.logGeneration) return;
    setSseState('live', 'Live');
  });

  source.addEventListener('log', (ev) => {
    if (gen !== state.logGeneration) return;
    try {
      const payload = JSON.parse(ev.data);
      appendLogChunk(payload);
      setSseState('live', 'Live');
    } catch {
      // ignore malformed frame
    }
  });

  source.addEventListener('done', (ev) => {
    if (gen !== state.logGeneration) return;
    let status = 'done';
    try {
      const payload = JSON.parse(ev.data);
      if (payload?.status) status = normStatus(payload.status);
    } catch {
      // ignore
    }
    try {
      source.close();
    } catch {
      // ignore
    }
    state.logSource = null;
    setSseState('idle', `Done (${status})`);
    if (state.drawerExecutionId) {
      refreshDrawerExecution(state.drawerExecutionId, { quiet: true });
    }
    loadAllData({ silent: true });
  });

  source.addEventListener('error', () => {
    if (gen !== state.logGeneration) return;
    if (source.readyState === EventSource.CLOSED) {
      setSseState('idle', 'Closed');
      state.logSource = null;
    } else {
      setSseState('error', 'Reconnecting…');
    }
  });
}

// ---------------------------------------------------------------------------
// Workers View
// ---------------------------------------------------------------------------

function renderWorkers() {
  let online = 0;
  let draining = 0;
  let offline = 0;
  let usedTotal = 0;
  let maxTotal = 0;

  for (const w of state.workers) {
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

  $('workers-sum-online').textContent = String(online);
  $('workers-sum-draining').textContent = String(draining);
  $('workers-sum-offline').textContent = String(offline);
  $('workers-sum-slots').textContent = `${usedTotal} / ${maxTotal}`;

  const tbody = $('workers-tbody');
  clear(tbody);
  if (state.workers.length === 0) {
    tbody.append(
      el(
        'tr',
        {},
        el('td', {
          colspan: 7,
          class: 'empty-cell',
          text: 'No workers registered yet. Start a worker agent or run in standalone mode.',
        })
      )
    );
    return;
  }

  for (const w of state.workers) {
    const used = Math.max(0, Number(w.used_slots || 0));
    const max = Math.max(1, Number(w.max_slots || 1));
    const pct = Math.min(100, Math.round((used / max) * 100));
    const fillCls = pct >= 100 ? 'slot-fill full' : pct >= 75 ? 'slot-fill high' : 'slot-fill';

    const tags = Array.isArray(w.tags) ? w.tags : [];
    const executors = Array.isArray(w.executors) ? w.executors : [];

    tbody.append(
      el(
        'tr',
        {},
        el(
          'td',
          {},
          el('div', { class: 'cell-primary mono', text: w.worker_key || shortId(w.id) }),
          w.hostname || w.version
            ? el('div', {
                class: 'cell-sub',
                text: [w.hostname, w.ip_addr, w.version ? `v${w.version}` : null]
                  .filter(Boolean)
                  .join(' · '),
              })
            : null
        ),
        el('td', { class: 'mono', text: w.worker_group || 'default' }),
        el(
          'td',
          {},
          tags.length > 0
            ? el('div', { class: 'tag-list' }, tags.map((t) => el('span', { class: 'tag', text: t })))
            : el('span', { class: 'muted-text', text: '—' })
        ),
        el(
          'td',
          {},
          executors.length > 0
            ? el(
                'div',
                { class: 'tag-list' },
                executors.map((ex) =>
                  el('span', {
                    class: `badge ${ex === 'http' ? 'badge-info' : 'badge-accent'}`,
                    text: ex,
                  })
                )
              )
            : el('span', { class: 'muted-text', text: '—' })
        ),
        el(
          'td',
          { class: 'slot-cell' },
          el(
            'div',
            { class: 'slot-meta' },
            el('span', { class: 'mono', text: `${used} / ${max}` }),
            el('span', { class: 'muted-text', text: `${pct}%` })
          ),
          el('div', { class: 'slot-bar' }, el('div', { class: fillCls, style: `width:${pct}%` }))
        ),
        el('td', {}, statusBadge(w.status)),
        el(
          'td',
          { title: formatDateTime(w.last_heartbeat_at) },
          el('div', { text: formatRelative(w.last_heartbeat_at) }),
          el('div', { class: 'cell-sub mono', text: formatDateTime(w.last_heartbeat_at) })
        )
      )
    );
  }
}

// ---------------------------------------------------------------------------
// Polling Lifecycle
// ---------------------------------------------------------------------------

function startPolling() {
  stopPolling();
  if (!state.autoRefresh) return;
  state.pollTimer = setInterval(() => {
    if (document.hidden) return;
    loadAllData({ silent: true });
  }, POLL_INTERVAL_MS);
}

function stopPolling() {
  if (state.pollTimer) {
    clearInterval(state.pollTimer);
    state.pollTimer = null;
  }
}

// ---------------------------------------------------------------------------
// Event Wiring
// ---------------------------------------------------------------------------

function bindEvents() {
  // Navigation
  document.querySelectorAll('.nav-item').forEach((btn) => {
    btn.addEventListener('click', () => setView(btn.dataset.view));
  });
  window.addEventListener('hashchange', () => {
    const h = location.hash.replace(/^#/, '');
    if (VIEW_TITLES[h]) setView(h, { pushHash: false });
  });

  // Mobile sidebar
  $('btn-menu').addEventListener('click', () => {
    $('sidebar').classList.add('open');
    $('sidebar-backdrop').hidden = false;
  });
  $('btn-sidebar-close').addEventListener('click', closeMobileSidebar);
  $('sidebar-backdrop').addEventListener('click', closeMobileSidebar);

  // Topbar controls
  $('namespace-select').addEventListener('change', (ev) => {
    state.namespace = ev.target.value;
    localStorage.setItem(NS_KEY, state.namespace);
    loadAllData();
  });

  $('btn-refresh').addEventListener('click', () => loadAllData());

  $('btn-auto-refresh').addEventListener('click', () => {
    state.autoRefresh = !state.autoRefresh;
    $('btn-auto-refresh').setAttribute('aria-pressed', String(state.autoRefresh));
    if (state.autoRefresh) {
      startPolling();
      loadAllData({ silent: true });
    } else {
      stopPolling();
    }
  });

  $('btn-theme').addEventListener('click', () => {
    const next = document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark';
    applyTheme(next);
  });

  $('btn-dismiss-error').addEventListener('click', () => setBannerError(null));

  // Overview quick buttons
  $('btn-overview-new-job').addEventListener('click', () => openJobModal(null));
  $('btn-view-all-execs').addEventListener('click', () => setView('executions'));

  // Jobs controls
  $('btn-new-job').addEventListener('click', () => openJobModal(null));
  $('jobs-search').addEventListener('input', () => renderJobs());
  $('jobs-filter-status').addEventListener('change', () => renderJobs());
  $('jobs-filter-executor').addEventListener('change', () => renderJobs());

  // Executions filters
  $('execs-search').addEventListener('input', () => renderExecutions());
  $('execs-filter-status').addEventListener('change', () => renderExecutions());
  $('execs-filter-trigger').addEventListener('change', () => renderExecutions());

  // Job Modal
  $('btn-job-modal-close').addEventListener('click', closeJobModal);
  $('btn-job-cancel').addEventListener('click', closeJobModal);
  $('job-modal').addEventListener('click', (ev) => {
    if (ev.target === $('job-modal')) closeJobModal();
  });
  $('job-schedule-kind').addEventListener('change', syncScheduleFields);
  $('job-executor-type').addEventListener('change', () => {
    if (!$('job-raw-config-toggle').checked) {
      syncExecutorFields();
    }
  });
  $('job-raw-config-toggle').addEventListener('change', () => {
    if ($('job-raw-config-toggle').checked) {
      try {
        const cfg = buildExecutorConfigFromStructured();
        $('job-executor-config-raw').value = JSON.stringify(cfg, null, 2);
      } catch {
        // leave existing raw JSON
      }
    } else {
      try {
        const cfg = parseJsonField($('job-executor-config-raw').value, 'executor_config');
        populateExecutorFields($('job-executor-type').value, cfg);
      } catch {
        // leave existing structured fields
      }
    }
    syncExecutorFields();
  });
  document.querySelectorAll('.preset-chip').forEach((chip) => {
    chip.addEventListener('click', () => {
      $('job-cron-expr').value = chip.dataset.cron;
    });
  });
  $('job-form').addEventListener('submit', handleJobFormSubmit);

  // Confirm Modal
  const closeConfirm = () => {
    $('confirm-modal').hidden = true;
    state.confirmAction = null;
  };
  $('btn-confirm-close').addEventListener('click', closeConfirm);
  $('btn-confirm-cancel').addEventListener('click', closeConfirm);
  $('confirm-modal').addEventListener('click', (ev) => {
    if (ev.target === $('confirm-modal')) closeConfirm();
  });
  $('btn-confirm-ok').addEventListener('click', async () => {
    const action = state.confirmAction;
    if (!action) return closeConfirm();
    $('btn-confirm-ok').disabled = true;
    try {
      await action();
      closeConfirm();
    } catch (err) {
      toast(err.message, 'error');
    } finally {
      $('btn-confirm-ok').disabled = false;
    }
  });

  // Drawer controls
  $('btn-drawer-close').addEventListener('click', closeExecutionDrawer);
  $('exec-drawer-backdrop').addEventListener('click', closeExecutionDrawer);
  $('btn-copy-exec-id').addEventListener('click', async () => {
    if (!state.drawerExecutionId) return;
    try {
      await navigator.clipboard.writeText(state.drawerExecutionId);
      toast('Copied execution ID', 'info', 2000);
    } catch {
      toast('Clipboard unavailable', 'error', 2000);
    }
  });
  $('btn-drawer-cancel-exec').addEventListener('click', () => {
    if (state.drawerExecutionId) handleCancelExecution(state.drawerExecutionId);
  });

  // Log console controls
  document.querySelectorAll('.stream-chip').forEach((chip) => {
    chip.addEventListener('click', () => {
      document.querySelectorAll('.stream-chip').forEach((c) => c.classList.remove('active'));
      chip.classList.add('active');
      state.logStreamFilter = chip.dataset.stream;
      rerenderLogConsole();
    });
  });

  $('log-wrap').addEventListener('change', (ev) => {
    $('log-console').classList.toggle('wrap', ev.target.checked);
  });

  $('log-console').addEventListener('scroll', () => {
    const c = $('log-console');
    const nearBottom = c.scrollHeight - c.scrollTop - c.clientHeight < 40;
    if (nearBottom) {
      $('btn-jump-bottom').hidden = true;
    } else if (state.logLines.length > 0 && $('log-autoscroll').checked) {
      $('log-autoscroll').checked = false;
      $('btn-jump-bottom').hidden = false;
    }
  });

  $('btn-jump-bottom').addEventListener('click', () => {
    const c = $('log-console');
    c.scrollTop = c.scrollHeight;
    $('log-autoscroll').checked = true;
    $('btn-jump-bottom').hidden = true;
  });

  $('btn-log-copy').addEventListener('click', async () => {
    const lines =
      state.logStreamFilter === 'all'
        ? state.logLines
        : state.logLines.filter((l) => l.stream === state.logStreamFilter);
    const text = lines.map((l) => stripAnsi(l.text)).join('\n');
    try {
      await navigator.clipboard.writeText(text);
      toast(`Copied ${lines.length} log line${lines.length === 1 ? '' : 's'}`, 'info', 2200);
    } catch {
      toast('Clipboard unavailable', 'error', 2200);
    }
  });

  $('btn-log-download').addEventListener('click', () => {
    const text = state.logLines
      .map((l) => `[${l.seq}][${l.stream}] ${stripAnsi(l.text)}`)
      .join('\n');
    const blob = new Blob([text], { type: 'text/plain;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `schedar-${state.selectedAttemptId || 'attempt'}.log`;
    document.body.append(a);
    a.click();
    a.remove();
    URL.revokeObjectURL(url);
  });

  // Escape key closes top-most overlay
  document.addEventListener('keydown', (ev) => {
    if (ev.key !== 'Escape') return;
    if (!$('confirm-modal').hidden) {
      $('confirm-modal').hidden = true;
      state.confirmAction = null;
    } else if (!$('job-modal').hidden) {
      closeJobModal();
    } else if (!$('exec-drawer').hidden) {
      closeExecutionDrawer();
    }
  });

  // Refresh immediately when tab regains visibility
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden && state.autoRefresh) {
      loadAllData({ silent: true });
    }
  });
}

// ---------------------------------------------------------------------------
// Bootstrap
// ---------------------------------------------------------------------------

function init() {
  initTheme();
  bindEvents();
  const initialHash = location.hash.replace(/^#/, '');
  setView(VIEW_TITLES[initialHash] ? initialHash : 'overview', { pushHash: false });
  loadAllData();
  startPolling();
}

init();
