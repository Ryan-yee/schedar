import type {
  DagDefinition,
  DagNode,
  DagNodeMode,
  DagNodePosition,
  ExecutorType,
} from '../types/api';

export const NODE_WIDTH = 216;
export const NODE_HEIGHT = 76;
export const COL_GAP = 88;
export const ROW_GAP = 42;
export const CANVAS_PAD = 48;

const NODE_KEY_PATTERN = /^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$/;

export const EXECUTOR_LABELS: Record<ExecutorType, string> = {
  shell: 'Shell',
  http: 'HTTP',
  grpc: 'gRPC',
  docker: 'Docker',
  k8s_job: 'K8s Job',
  sdk: 'SDK',
};

export function defaultExecutorConfig(executorType: ExecutorType): Record<string, unknown> {
  switch (executorType) {
    case 'shell':
      return { command: 'echo "hello"' };
    case 'http':
      return { method: 'GET', url: 'https://example.com' };
    case 'grpc':
      return { endpoint: 'http://127.0.0.1:50051', service: '', method: '' };
    case 'docker':
      return { image: 'alpine:3.20', command: ['echo', 'hello'] };
    case 'k8s_job':
      return { namespace: 'default', image: 'alpine:3.20', command: ['echo', 'hello'] };
    case 'sdk':
      return { handler: 'my_handler' };
  }
}

export function generateUniqueNodeKey(base: string, existingKeys: Iterable<string>): string {
  const used = new Set(existingKeys);
  const cleanBase = base.replace(/[^a-zA-Z0-9_-]/g, '_').toLowerCase() || 'step';
  let idx = 1;
  while (used.has(`${cleanBase}_${idx}`)) {
    idx += 1;
  }
  return `${cleanBase}_${idx}`;
}

export function createDefaultNode(
  executorType: ExecutorType,
  existingKeys: Iterable<string>,
  mode: DagNodeMode = 'normal'
): DagNode {
  const prefix = mode === 'dynamic_map' ? 'map' : executorType;
  const key = generateUniqueNodeKey(prefix, existingKeys);
  return {
    key,
    label: mode === 'dynamic_map' ? `Map ${key}` : `${EXECUTOR_LABELS[executorType]} ${key}`,
    executor_type: executorType,
    executor_config: defaultExecutorConfig(executorType),
    params_json: {},
    secret_refs: [],
    mode,
    shard_total: 1,
    map_config:
      mode === 'dynamic_map'
        ? {
            map_from: 'nodes.list_items.output.items',
            max_concurrency: 10,
            max_items: 1000,
            empty_policy: 'skip',
          }
        : null,
    target_group: 'default',
    target_tags: [],
    priority: 0,
    timeout_ms: 300_000,
    max_attempts: 1,
    retry_backoff_ms: 10_000,
    retry_backoff_factor: 2.0,
    retry_max_backoff_ms: 300_000,
  };
}

export function createStarterMapReduceDag(): DagDefinition {
  const nodes: DagNode[] = [
    {
      key: 'list_items',
      label: 'List Items',
      executor_type: 'shell',
      executor_config: {
        command: 'printf \'::schedar:output::{"items":["alpha","beta","gamma"]}\\n\'',
      },
      params_json: {},
      secret_refs: [],
      mode: 'normal',
      shard_total: 1,
      map_config: null,
      target_group: 'default',
      target_tags: [],
      priority: 0,
      timeout_ms: 300_000,
      max_attempts: 1,
      retry_backoff_ms: 10_000,
      retry_backoff_factor: 2.0,
      retry_max_backoff_ms: 300_000,
    },
    {
      key: 'process_item',
      label: 'Process Item',
      executor_type: 'shell',
      executor_config: {
        command: 'printf \'::schedar:output::{"index":{{item_index}},"item":"{{item}}"}\\n\'',
      },
      params_json: {},
      secret_refs: [],
      mode: 'dynamic_map',
      shard_total: 1,
      map_config: {
        map_from: 'nodes.list_items.output.items',
        max_concurrency: 5,
        max_items: 100,
        empty_policy: 'skip',
      },
      target_group: 'default',
      target_tags: [],
      priority: 0,
      timeout_ms: 300_000,
      max_attempts: 1,
      retry_backoff_ms: 10_000,
      retry_backoff_factor: 2.0,
      retry_max_backoff_ms: 300_000,
    },
    {
      key: 'summarize',
      label: 'Summarize',
      executor_type: 'shell',
      executor_config: {
        command: "printf '%s\\n' '{{nodes.process_item.outputs}}'",
      },
      params_json: {},
      secret_refs: [],
      mode: 'normal',
      shard_total: 1,
      map_config: null,
      target_group: 'default',
      target_tags: [],
      priority: 0,
      timeout_ms: 300_000,
      max_attempts: 1,
      retry_backoff_ms: 10_000,
      retry_backoff_factor: 2.0,
      retry_max_backoff_ms: 300_000,
    },
  ];
  const edges = [
    { from: 'list_items', to: 'process_item', condition: 'on_success' as const, expr: null },
    { from: 'process_item', to: 'summarize', condition: 'on_success' as const, expr: null },
  ];
  const dag: DagDefinition = { schema_version: 1, nodes, edges };
  dag.ui = { positions: autoLayoutDag(dag) };
  return dag;
}

export function createLinearStarterDag(): DagDefinition {
  const nodes: DagNode[] = [
    {
      key: 'prepare',
      label: 'Prepare',
      executor_type: 'shell',
      executor_config: { command: 'echo "prepare"' },
      params_json: {},
      secret_refs: [],
      mode: 'normal',
      shard_total: 1,
      map_config: null,
      target_group: 'default',
      target_tags: [],
      priority: 0,
      timeout_ms: 300_000,
      max_attempts: 1,
      retry_backoff_ms: 10_000,
      retry_backoff_factor: 2.0,
      retry_max_backoff_ms: 300_000,
    },
    {
      key: 'execute',
      label: 'Execute',
      executor_type: 'shell',
      executor_config: { command: 'echo "execute"' },
      params_json: {},
      secret_refs: [],
      mode: 'normal',
      shard_total: 1,
      map_config: null,
      target_group: 'default',
      target_tags: [],
      priority: 0,
      timeout_ms: 300_000,
      max_attempts: 1,
      retry_backoff_ms: 10_000,
      retry_backoff_factor: 2.0,
      retry_max_backoff_ms: 300_000,
    },
  ];
  const edges = [{ from: 'prepare', to: 'execute', condition: 'on_success' as const, expr: null }];
  const dag: DagDefinition = { schema_version: 1, nodes, edges };
  dag.ui = { positions: autoLayoutDag(dag) };
  return dag;
}

export function autoLayoutDag(dag: DagDefinition): Record<string, DagNodePosition> {
  const positions: Record<string, DagNodePosition> = {};
  if (dag.nodes.length === 0) return positions;

  const nodeKeys = new Set(dag.nodes.map((n) => n.key));
  const inDegree = new Map<string, number>();
  const outgoing = new Map<string, string[]>();
  const level = new Map<string, number>();

  for (const node of dag.nodes) {
    inDegree.set(node.key, 0);
    outgoing.set(node.key, []);
    level.set(node.key, 0);
  }

  for (const edge of dag.edges) {
    if (!nodeKeys.has(edge.from) || !nodeKeys.has(edge.to) || edge.from === edge.to) continue;
    outgoing.get(edge.from)?.push(edge.to);
    inDegree.set(edge.to, (inDegree.get(edge.to) ?? 0) + 1);
  }

  const queue: string[] = [];
  for (const node of dag.nodes) {
    if ((inDegree.get(node.key) ?? 0) === 0) {
      queue.push(node.key);
    }
  }

  let visited = 0;
  let maxLevel = 0;
  while (queue.length > 0) {
    const curr = queue.shift() as string;
    visited += 1;
    const currLevel = level.get(curr) ?? 0;
    for (const next of outgoing.get(curr) ?? []) {
      const candidate = currLevel + 1;
      if (candidate > (level.get(next) ?? 0)) {
        level.set(next, candidate);
        if (candidate > maxLevel) maxLevel = candidate;
      }
      const rem = (inDegree.get(next) ?? 1) - 1;
      inDegree.set(next, rem);
      if (rem === 0) queue.push(next);
    }
  }

  // Place any nodes participating in cycles in a trailing column.
  if (visited < dag.nodes.length) {
    const fallbackLevel = maxLevel + 1;
    for (const node of dag.nodes) {
      if ((inDegree.get(node.key) ?? 0) > 0) {
        level.set(node.key, fallbackLevel);
        maxLevel = Math.max(maxLevel, fallbackLevel);
      }
    }
  }

  const columns = new Map<number, string[]>();
  for (const node of dag.nodes) {
    const col = level.get(node.key) ?? 0;
    const arr = columns.get(col) ?? [];
    arr.push(node.key);
    columns.set(col, arr);
  }

  let maxRows = 1;
  for (const colNodes of columns.values()) {
    if (colNodes.length > maxRows) maxRows = colNodes.length;
  }

  const totalHeight = maxRows * NODE_HEIGHT + (maxRows - 1) * ROW_GAP;
  for (const [col, colNodes] of columns.entries()) {
    const colHeight = colNodes.length * NODE_HEIGHT + (colNodes.length - 1) * ROW_GAP;
    const startY = CANVAS_PAD + (totalHeight - colHeight) / 2;
    colNodes.forEach((key, rowIdx) => {
      positions[key] = {
        x: CANVAS_PAD + col * (NODE_WIDTH + COL_GAP),
        y: startY + rowIdx * (NODE_HEIGHT + ROW_GAP),
      };
    });
  }

  return positions;
}

export function ensurePositions(dag: DagDefinition): Record<string, DagNodePosition> {
  const existing = dag.ui?.positions ?? {};
  const computed = autoLayoutDag(dag);
  const result: Record<string, DagNodePosition> = {};
  for (const node of dag.nodes) {
    const saved = existing[node.key];
    if (saved && Number.isFinite(saved.x) && Number.isFinite(saved.y)) {
      result[node.key] = { x: saved.x, y: saved.y };
    } else {
      result[node.key] = computed[node.key] ?? { x: CANVAS_PAD, y: CANVAS_PAD };
    }
  }
  return result;
}

export function computeBezierEdgePath(
  fromPos: DagNodePosition,
  toPos: DagNodePosition
): { path: string; midX: number; midY: number } {
  const x1 = fromPos.x + NODE_WIDTH;
  const y1 = fromPos.y + NODE_HEIGHT / 2;
  const x2 = toPos.x;
  const y2 = toPos.y + NODE_HEIGHT / 2;
  const dx = Math.max(48, Math.abs(x2 - x1) * 0.45);
  const cx1 = x1 + dx;
  const cx2 = x2 - dx;
  return {
    path: `M ${x1} ${y1} C ${cx1} ${y1}, ${cx2} ${y2}, ${x2} ${y2}`,
    midX: (x1 + x2) / 2,
    midY: (y1 + y2) / 2,
  };
}

export function computeCanvasBounds(
  nodes: DagNode[],
  positions: Record<string, DagNodePosition>
): { width: number; height: number; minX: number; minY: number } {
  if (nodes.length === 0) {
    return { width: 800, height: 420, minX: 0, minY: 0 };
  }
  let minX = Infinity;
  let minY = Infinity;
  let maxX = -Infinity;
  let maxY = -Infinity;
  for (const node of nodes) {
    const p = positions[node.key] ?? { x: CANVAS_PAD, y: CANVAS_PAD };
    minX = Math.min(minX, p.x);
    minY = Math.min(minY, p.y);
    maxX = Math.max(maxX, p.x + NODE_WIDTH);
    maxY = Math.max(maxY, p.y + NODE_HEIGHT);
  }
  return {
    minX: minX - CANVAS_PAD,
    minY: minY - CANVAS_PAD,
    width: Math.max(360, maxX - minX + CANVAS_PAD * 2),
    height: Math.max(180, maxY - minY + CANVAS_PAD * 2),
  };
}

export function validateDagClient(dag: DagDefinition): string[] {
  const errors: string[] = [];
  if (!Array.isArray(dag.nodes) || dag.nodes.length === 0) {
    errors.push('DAG must contain at least one node.');
    return errors;
  }

  const keys = new Set<string>();
  for (const node of dag.nodes) {
    const key = (node.key || '').trim();
    if (!key) {
      errors.push('Every node must have a non-empty key.');
      continue;
    }
    if (!NODE_KEY_PATTERN.test(key)) {
      errors.push(
        `Invalid node key "${key}" (use letters, numbers, ".", "_", "-", starting with alphanumeric).`
      );
    }
    if (keys.has(key)) {
      errors.push(`Duplicate node key "${key}".`);
    }
    keys.add(key);

    if (node.mode === 'shard' && (!Number.isInteger(node.shard_total) || node.shard_total < 1)) {
      errors.push(`Node "${key}" with mode "shard" requires shard_total >= 1.`);
    }
    if (node.mode === 'dynamic_map') {
      const cfg = node.map_config;
      if (!cfg || !cfg.map_from || !cfg.map_from.trim()) {
        errors.push(`Node "${key}" (dynamic_map) requires map_config.map_from.`);
      } else {
        if (cfg.max_concurrency < 1 || cfg.max_concurrency > 1000) {
          errors.push(`Node "${key}" max_concurrency must be in 1..1000.`);
        }
        if (cfg.max_items < 1 || cfg.max_items > 1000) {
          errors.push(`Node "${key}" max_items must be in 1..1000.`);
        }
      }
    }
    if (node.timeout_ms <= 0) {
      errors.push(`Node "${key}" timeout_ms must be > 0.`);
    }
    if (node.max_attempts < 1) {
      errors.push(`Node "${key}" max_attempts must be >= 1.`);
    }
  }

  const seenEdges = new Set<string>();
  const inDegree = new Map<string, number>();
  const outgoing = new Map<string, string[]>();
  for (const key of keys) {
    inDegree.set(key, 0);
    outgoing.set(key, []);
  }

  for (const edge of dag.edges ?? []) {
    if (!keys.has(edge.from)) {
      errors.push(`Edge source "${edge.from}" does not match any node.`);
      continue;
    }
    if (!keys.has(edge.to)) {
      errors.push(`Edge target "${edge.to}" does not match any node.`);
      continue;
    }
    if (edge.from === edge.to) {
      errors.push(`Self-loop edge on "${edge.from}" is not allowed.`);
      continue;
    }
    const sig = `${edge.from}->${edge.to}`;
    if (seenEdges.has(sig)) {
      errors.push(`Duplicate edge "${edge.from} -> ${edge.to}".`);
      continue;
    }
    seenEdges.add(sig);
    outgoing.get(edge.from)?.push(edge.to);
    inDegree.set(edge.to, (inDegree.get(edge.to) ?? 0) + 1);
  }

  // Kahn topological sort to detect cycles.
  const queue: string[] = [];
  for (const [k, deg] of inDegree.entries()) {
    if (deg === 0) queue.push(k);
  }
  let visited = 0;
  while (queue.length > 0) {
    const curr = queue.shift() as string;
    visited += 1;
    for (const next of outgoing.get(curr) ?? []) {
      const rem = (inDegree.get(next) ?? 1) - 1;
      inDegree.set(next, rem);
      if (rem === 0) queue.push(next);
    }
  }
  if (visited < keys.size) {
    errors.push('Cycle detected in DAG edges.');
  }

  return errors;
}

export function normalizeDagForSave(dag: DagDefinition): DagDefinition {
  const positions = ensurePositions(dag);
  return {
    schema_version: dag.schema_version || 1,
    nodes: dag.nodes.map((node) => ({
      ...node,
      key: node.key.trim(),
      label: node.label?.trim() ? node.label.trim() : null,
      map_config: node.mode === 'dynamic_map' ? (node.map_config ?? null) : null,
      shard_total: node.mode === 'shard' ? Math.max(1, node.shard_total || 1) : 1,
    })),
    edges: dag.edges.map((edge) => ({
      from: edge.from,
      to: edge.to,
      condition: edge.condition,
      expr: edge.expr?.trim() ? edge.expr.trim() : null,
    })),
    ui: {
      positions,
      ...(dag.ui?.viewport !== undefined ? { viewport: dag.ui.viewport } : {}),
    },
  };
}
