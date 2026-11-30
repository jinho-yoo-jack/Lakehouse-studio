import { act, renderHook, waitFor } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { useRuns } from './useRuns';
import { fixtureWorkflow as wf } from '../test/fixtures';

afterEach(() => { vi.unstubAllGlobals(); });
const record = { id: 'run-1', workflowId: 'wf', workflowName: wf.name, revision: 3, status: 'running', createdAt: '2026-01-01T00:00:00Z', events: [] };
const plan = { workflowId: 'wf', revision: 3, sparkConnectionId: 'spark', requiresWrite: true, steps: [{ nodeId: 'sink', label: '쓰기', operation: { kind: 'sink', strategy: 'iceberg', config: { table: 'lake.default.t', mode: 'append' } } }], sql: [], warnings: [] };
const response = (body: unknown) => new Response(JSON.stringify(body));
function mockApi() {
  return vi.fn(async (url: string, opts?: RequestInit) => {
    if (url === '/api/runs?workflowId=wf') return response([]);
    if (url === '/api/compile') return response(plan);
    if (url === '/api/runs' && opts?.method === 'POST') return response(record);
    if (url === '/api/runs/run-1/cancel') return response({ ...record, status: 'cancel_requested' });
    if (url === '/api/runs/run-1') return response(record);
    throw new Error(`unexpected ${url}`);
  });
}
it('blocks dirty draft execution before compiling or sending a run', async () => {
  const fetcher = mockApi(); vi.stubGlobal('fetch', fetcher);
  const { result } = renderHook(() => useRuns({ ...wf, name: '미저장' }, wf));
  await act(() => result.current.prepare());
  expect(result.current.error).toContain('저장');
  expect(fetcher.mock.calls.some(([url]) => url === '/api/runs' || url === '/api/compile')).toBe(false);
});
it('requires confirmation for a generic sink plan and keeps cancel_requested honest', async () => {
  const fetcher = mockApi(); vi.stubGlobal('fetch', fetcher);
  const { result } = renderHook(() => useRuns(wf, wf));
  await waitFor(() => expect(result.current.loading).toBe(false));
  await act(() => result.current.prepare());
  expect(result.current.writePlan).toEqual(plan);
  expect(fetcher.mock.calls.some(([url]) => url === '/api/runs')).toBe(false);
  await act(() => result.current.confirm());
  const payload = JSON.parse(fetcher.mock.calls.find(([url]) => url === '/api/runs')![1]!.body as string);
  expect(payload).toMatchObject({ workflowId: 'wf', revision: 3, confirmWrites: true });
  expect(payload.idempotencyKey).toMatch(/^[a-f0-9-]{36}$/);
  await act(() => result.current.cancel());
  expect(result.current.active?.status).toBe('cancel_requested');
  expect(result.current.active?.status).not.toBe('cancelled');
});
it('reuses idempotency key after ambiguous network failure, without automatic writes', async () => {
  const normal = mockApi();
  const keys: string[] = [];
  vi.stubGlobal('fetch', vi.fn(async (url: string, options?: RequestInit) => {
    if (url === '/api/compile') return response({ ...plan, requiresWrite: false });
    if (url === '/api/runs') { keys.push(JSON.parse(options!.body as string).idempotencyKey); if (keys.length === 1) throw new TypeError('lost response'); return response(record); }
    return normal(url, options);
  }));
  const { result } = renderHook(() => useRuns(wf, wf));
  await act(() => result.current.prepare());
  expect(result.current.error).toContain('API');
  expect(keys).toHaveLength(1);
  await act(() => result.current.prepare());
  expect(keys).toHaveLength(2);
  expect(keys[1]).toBe(keys[0]);
});