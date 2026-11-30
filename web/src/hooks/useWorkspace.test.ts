import { act, renderHook, waitFor } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { useWorkspace } from './useWorkspace';
import { fixtureWorkflow as wf } from '../test/fixtures';

afterEach(() => vi.unstubAllGlobals());
const response = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status });
function mockApi() {
  return vi.fn(async (url: string, opts?: RequestInit) => {
    if (url === '/api/workflows') return response([wf]);
    if (url === '/api/workflows/wf' && opts?.method === 'PUT') return response({ ...JSON.parse(opts.body as string), revision: 4 });
    if (url === '/api/workflows/wf') return response(wf);
    if (url === '/api/connections' || url === '/api/node-types') return response([]);
    throw new Error(`unexpected ${url}`);
  });
}
it('loads actual records, edits a separate draft, and saves with optimistic revision', async () => {
  const fetcher = mockApi(); vi.stubGlobal('fetch', fetcher);
  const { result } = renderHook(useWorkspace);
  await waitFor(() => expect(result.current.loading).toBe(false));
  expect(result.current.saved).toEqual(wf);
  act(() => result.current.edit({ ...result.current.draft!, name: '수정된 이름' }));
  expect(result.current.saved?.name).toBe(wf.name);
  await act(() => result.current.save());
  expect(fetcher).toHaveBeenCalledWith('/api/workflows/wf', expect.objectContaining({ method: 'PUT', body: JSON.stringify({ ...wf, name: '수정된 이름' }) }));
  expect(result.current.saved?.revision).toBe(4);
  expect(result.current.draft).toEqual(result.current.saved);
});
it('keeps draft after 409 and exposes a reload action instead of overwriting', async () => {
  const fetcher = mockApi(); vi.stubGlobal('fetch', fetcher);
  const { result } = renderHook(useWorkspace);
  await waitFor(() => expect(result.current.saved).toEqual(wf));
  act(() => result.current.edit({ ...wf, name: '내 편집' }));
  fetcher.mockImplementation(async () => response({ error: 'stale_revision' }, 409));
  await act(() => result.current.save());
  expect(result.current.conflict).toBe(true);
  expect(result.current.draft?.name).toBe('내 편집');
  expect(result.current.saved?.revision).toBe(3);
});
it('shows offline error and no synthetic workflow when API fails', async () => {
  vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new Error('offline')));
  const { result } = renderHook(useWorkspace);
  await waitFor(() => expect(result.current.loading).toBe(false));
  expect(result.current.workflows).toEqual([]);
  expect(result.current.draft).toBeNull();
  expect(result.current.error).toContain('API');
});