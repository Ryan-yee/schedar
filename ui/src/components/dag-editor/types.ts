import type { DagEdgeCondition, ExecutorType, WorkflowDetail, WorkflowPayload } from '../../types/api';

export interface DagEditorProps {
  open: boolean;
  namespace: string;
  detail: WorkflowDetail | null;
  onSave: (payload: WorkflowPayload, editingId: string | null) => Promise<void>;
  onClose: () => void;
}

export const EXECUTOR_TYPES: ExecutorType[] = ['shell', 'http', 'grpc', 'docker', 'k8s_job', 'sdk'];

export type DragState =
  | { kind: 'pan'; startX: number; startY: number; origPanX: number; origPanY: number }
  | {
      kind: 'node';
      nodeKey: string;
      startX: number;
      startY: number;
      origX: number;
      origY: number;
    }
  | { kind: 'connect'; fromKey: string; cursorX: number; cursorY: number };

export function edgeColor(condition: DagEdgeCondition, selected: boolean): string {
  if (selected) return 'var(--accent)';
  if (condition === 'on_failure') return 'var(--danger)';
  if (condition === 'always') return 'var(--warning)';
  return 'var(--line-strong)';
}

export function truncateText(text: string, maxLen: number): string {
  return text.length > maxLen ? `${text.slice(0, maxLen - 1)}…` : text;
}

export function parseCommandList(raw: string): string[] {
  const trimmed = raw.trim();
  if (!trimmed) return [];
  if (trimmed.startsWith('[')) {
    try {
      const parsed = JSON.parse(trimmed);
      if (Array.isArray(parsed)) return parsed.map((v) => String(v));
    } catch {
      // Fallback to whitespace split below.
    }
  }
  return trimmed.split(/\s+/).filter(Boolean);
}

export function formatCommandList(val: unknown): string {
  if (Array.isArray(val)) return val.map((v) => String(v)).join(' ');
  if (typeof val === 'string') return val;
  return '';
}
