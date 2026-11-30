export const nodeKinds = ['manual_trigger', 'sample_source', 'jdbc_source', 'filter', 'select', 'aggregate', 'join', 'iceberg_sink', 'preview', 'trino_check'] as const;
export type NodeKind = typeof nodeKinds[number];
export interface NodeTypeInfo { kind: NodeKind; title: string; description: string; category: string; strategyId?: string }
export type Config = Record<string, unknown>;
export interface WorkflowNode { id: string; kind: NodeKind; label: string; position: { x: number; y: number }; config: Config }
export interface WorkflowEdge { id: string; source: string; target: string; targetHandle?: string | null }
export interface Workflow {
  id: string; name: string; description: string; revision: number;
  nodes: WorkflowNode[]; edges: WorkflowEdge[];
  settings: { sparkConnectionId: string; catalogConnectionId?: string | null };
}
export type ConnectionKind = 'spark' | 'postgres' | 'mysql' | 'iceberg_rest' | 's3' | 'trino';
export interface ConnectionDefinition { id: string; name: string; kind: ConnectionKind; endpoint: string; config: Record<string, string>; secretRefs: Record<string, string> }
export interface ValidationIssue { nodeId?: string; code: string; message: string }
export interface ValidationResult { valid: boolean; errors: ValidationIssue[]; warnings: ValidationIssue[] }
export interface ExecutionPlan {
  workflowId: string; revision: number; sparkConnectionId: string; catalogConnectionId?: string | null;
  requiresWrite: boolean; steps: { nodeId: string; label: string; operation: { kind: string; [key: string]: unknown } }[];
  sql: string[]; warnings: string[];
}
export type RunStatus = 'queued' | 'running' | 'succeeded' | 'failed' | 'cancel_requested' | 'cancelled' | 'interrupted';
export interface RunRecord {
  id: string; workflowId: string; workflowName: string; revision: number; status: RunStatus;
  createdAt: string; startedAt?: string | null; finishedAt?: string | null;
  events: { at: string; nodeId: string; status: string; message: string; rows?: number; output?: unknown }[];
  result?: { preview?: { columns: string[]; rows: unknown[][] } | null; checks: { nodeId: string; rowCount: number; passed: boolean }[] } | null;
  error?: string | null;
}
export interface RunRequest { workflowId: string; revision: number; idempotencyKey: string; confirmWrites: boolean }