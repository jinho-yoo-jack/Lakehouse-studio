import type { RunRequest, RunRecord, Workflow, ConnectionDefinition, ExecutionPlan, ValidationResult, NodeTypeInfo } from './types';

export class ApiError extends Error {
  constructor(message: string, public status: number, public details: unknown = null) { super(message); }
}
export let sessionToken = '';
export function setSessionToken(value: string) { sessionToken = value; }
export async function request<T>(path: string, method = 'GET', body?: unknown): Promise<T> {
  let response: Response;
  try {
    response = await fetch(`/api${path}`, {
      method,
      headers: { Accept: 'application/json', ...(body === undefined ? {} : { 'Content-Type': 'application/json' }), ...(sessionToken ? { Authorization: `Bearer ${sessionToken}` } : {}) },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(20000),
      cache: 'no-store',
    });
  } catch {
    throw new ApiError('API에 연결할 수 없거나 응답 시간이 초과되었습니다. 127.0.0.1:8787 서버를 확인하고 다시 시도하세요.', 0);
  }
  if (response.status === 204) return undefined as T;
  const payload = await response.json().catch(() => null);
  if (!response.ok) {
    throw new ApiError(payload?.message || payload?.error || `API 요청 실패 (HTTP ${response.status}). 서버 상태를 확인하세요.`, response.status, payload?.details);
  }
  if (payload === null) throw new ApiError('API 응답이 올바른 JSON이 아닙니다.', response.status);
  return payload as T;
}
export const api = {
  nodeTypes: () => request<NodeTypeInfo[]>('/node-types'),
  workflows: () => request<Workflow[]>('/workflows'),
  workflow: (id: string) => request<Workflow>(`/workflows/${encodeURIComponent(id)}`),
  saveWorkflow: (value: Workflow, exists: boolean) => request<Workflow>(exists ? `/workflows/${encodeURIComponent(value.id)}` : '/workflows', exists ? 'PUT' : 'POST', value),
  deleteWorkflow: (id: string) => request<void>(`/workflows/${encodeURIComponent(id)}`, 'DELETE'),
  connections: () => request<ConnectionDefinition[]>('/connections'),
  saveConnection: (value: ConnectionDefinition, exists: boolean) => request<ConnectionDefinition>(exists ? `/connections/${encodeURIComponent(value.id)}` : '/connections', exists ? 'PUT' : 'POST', value),
  deleteConnection: (id: string) => request<void>(`/connections/${encodeURIComponent(id)}`, 'DELETE'),
  validate: (value: Workflow) => request<ValidationResult>('/validate', 'POST', value),
  compile: (value: Workflow) => request<ExecutionPlan>('/compile', 'POST', value),
  runs: (id: string) => request<RunRecord[]>(`/runs?workflowId=${encodeURIComponent(id)}`),
  run: (id: string) => request<RunRecord>(`/runs/${encodeURIComponent(id)}`),
  startRun: (value: RunRequest) => request<RunRecord>('/runs', 'POST', value),
  cancel: (id: string) => request<RunRecord>(`/runs/${encodeURIComponent(id)}/cancel`, 'POST'),
};