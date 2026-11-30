import { afterEach, expect, it, vi } from 'vitest';
import { api, ApiError, request, setSessionToken } from './api';

afterEach(() => { vi.unstubAllGlobals(); setSessionToken(''); });
it('sends saved revision, confirmation and idempotency explicitly to /api/runs', async () => {
  const fetcher = vi.fn().mockResolvedValue(new Response(JSON.stringify({ id: 'run-1', status: 'queued' })));
  vi.stubGlobal('fetch', fetcher);
  const payload = { workflowId: 'wf', revision: 3, idempotencyKey: 'unique-id', confirmWrites: false };
  await api.startRun(payload);
  expect(fetcher).toHaveBeenCalledWith('/api/runs', expect.objectContaining({ method: 'POST', body: JSON.stringify(payload) }));
});
it('preserves server conflict details and never falls back to synthetic records', async () => {
  vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response(JSON.stringify({ error: 'stale_revision', message: '서버 리비전 충돌', details: [{ code: 'revision' }] }), { status: 409 })));
  await expect(request('/workflows/wf', 'PUT', {})).rejects.toMatchObject({ status: 409, message: '서버 리비전 충돌', details: [{ code: 'revision' }] });
});
it('reports unavailable API and accepts 204 deletions', async () => {
  vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new TypeError('network failed')));
  await expect(api.workflows()).rejects.toBeInstanceOf(ApiError);
  vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response(null, { status: 204 })));
  await expect(api.deleteWorkflow('wf')).resolves.toBeUndefined();
});