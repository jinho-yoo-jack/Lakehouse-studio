import type { ExecutionPlan, RunRecord, Workflow } from '../types';
import { useCallback, useEffect, useRef, useState } from 'react';
import { api } from '../api';
import { runDisabledReason } from '../domain';
import { messageOf } from '../components/ui';
export interface RunsState {
  runs: RunRecord[]; active: RunRecord | null; loading: boolean; busy: boolean; error: string;
  writePlan: ExecutionPlan | null;
  refresh: () => Promise<void>; choose: (run: RunRecord) => void; prepare: () => Promise<void>;
  confirm: () => Promise<void>; dismiss: () => void; cancel: () => Promise<void>;
}
export const isActiveRun = (run: RunRecord | null) => !!run && ['queued', 'running', 'cancel_requested'].includes(run.status);

export function useRuns(draft: Workflow | null, saved: Workflow | null): RunsState {
  const [runs, setRuns] = useState<RunRecord[]>([]);
  const [active, setActive] = useState<RunRecord | null>(null);
  const [loading, setLoading] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const [writePlan, setWritePlan] = useState<ExecutionPlan | null>(null);
  const pending = useRef<{ workflowId: string; revision: number; key: string } | null>(null);
  const lock = useRef(false);
  const context = useRef({ draft, saved }); context.current = { draft, saved };
  const id = saved?.id;
  const update = (run: RunRecord) => {
    if (context.current.saved?.id !== run.workflowId) return;
    setActive(run); setRuns(list => [run, ...list.filter(r => r.id !== run.id)]);
  };
  const refresh = useCallback(async () => {
    if (!id) return;
    setLoading(true); setError('');
    try {
      const list = await api.runs(id);
      if (context.current.saved?.id !== id) return;
      setRuns(list); setActive(previous => previous && previous.workflowId === id ? list.find(r => r.id === previous.id) || previous : list[0] || null);
    } catch (err) { if (context.current.saved?.id === id) setError(messageOf(err)); }
    finally { if (context.current.saved?.id === id) setLoading(false); }
  }, [id]);
  useEffect(() => { setRuns([]); setActive(null); setWritePlan(null); setError(''); setLoading(false); void refresh(); }, [refresh]);
  useEffect(() => {
    if (!active || !isActiveRun(active)) return;
    let stopped = false;
    let timer: ReturnType<typeof setTimeout>;
    const poll = async () => {
      try { const run = await api.run(active.id); if (!stopped) { update(run); setError(''); } }
      catch (err) { if (!stopped) setError(`실행 상태 갱신 실패: ${messageOf(err)}`); }
      if (!stopped) timer = setTimeout(poll, 1500);
    };
    timer = setTimeout(poll, 1500);
    return () => { stopped = true; clearTimeout(timer); };
  }, [active?.id, active?.status]);
  const submit = async (confirmWrites: boolean, snapshot: Workflow) => {
    const guard = runDisabledReason(context.current.draft, context.current.saved);
    if (guard || context.current.saved?.revision !== snapshot.revision || context.current.saved?.id !== snapshot.id) throw new Error(guard || '저장된 리비전이 변경되었습니다. 다시 검토하세요.');
    if (!pending.current || pending.current.workflowId !== snapshot.id || pending.current.revision !== snapshot.revision) pending.current = { workflowId: snapshot.id, revision: snapshot.revision, key: crypto.randomUUID() };
    const run = await api.startRun({ workflowId: snapshot.id, revision: snapshot.revision, confirmWrites, idempotencyKey: pending.current.key });
    update(run); pending.current = null; setWritePlan(null);
  };
  const prepare = async () => {
    if (lock.current) return;
    const reason = runDisabledReason(draft, saved);
    if (reason || !saved) { setError(reason); return; }
    lock.current = true; setBusy(true); setError('');
    try {
      const plan = await api.compile(saved);
      if (plan.requiresWrite) setWritePlan(plan);
      else await submit(false, saved);
    } catch (err) { setError(messageOf(err)); }
    finally { lock.current = false; setBusy(false); }
  };
  const confirm = async () => {
    if (!writePlan || !saved || lock.current) return;
    lock.current = true; setBusy(true); setError('');
    try {
      if (writePlan.revision !== saved.revision || writePlan.workflowId !== saved.id) throw new Error('실행 계획의 리비전이 변경되었습니다. 다시 검토하세요.');
      await submit(true, saved);
    } catch (err) { setError(messageOf(err)); }
    finally { lock.current = false; setBusy(false); }
  };
  const cancel = async () => {
    if (!active || !isActiveRun(active) || lock.current) return;
    lock.current = true; setBusy(true); setError('');
    try { update(await api.cancel(active.id)); } catch (err) { setError(messageOf(err)); }
    finally { lock.current = false; setBusy(false); }
  };
  return { runs, active, loading, busy, error, writePlan, refresh, choose: setActive, prepare, confirm, dismiss: () => setWritePlan(null), cancel };
}