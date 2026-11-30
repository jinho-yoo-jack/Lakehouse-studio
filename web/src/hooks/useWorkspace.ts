import type { Workflow, ConnectionDefinition, NodeTypeInfo, ValidationResult, ExecutionPlan } from '../types';
import { useCallback, useEffect, useRef, useState } from 'react';
import { api, ApiError } from '../api';
import { isDirty, makeNode } from '../domain';
import { messageOf } from '../components/ui';
export interface Workspace {
  workflows: Workflow[]; connections: ConnectionDefinition[]; nodeTypes: NodeTypeInfo[];
  draft: Workflow | null; saved: Workflow | null; loading: boolean; busy: boolean; error: string; conflict: boolean; notice: string;
  validation: ValidationResult | null; plan: ExecutionPlan | null;
  reload: () => Promise<void>; select: (id: string) => Promise<void>; create: () => void;
  edit: (next: Workflow) => void; save: () => Promise<void>; remove: () => Promise<void>;
  validate: () => Promise<void>; compile: () => Promise<void>;
  saveConnection: (value: ConnectionDefinition) => Promise<void>; deleteConnection: (id: string) => Promise<void>;
}
export function useWorkspace(): Workspace {
  const [workflows, setWorkflows] = useState<Workflow[]>([]);
  const [connections, setConnections] = useState<ConnectionDefinition[]>([]);
  const [nodeTypes, setNodeTypes] = useState<NodeTypeInfo[]>([]);
  const [draft, setDraft] = useState<Workflow | null>(null);
  const [saved, setSaved] = useState<Workflow | null>(null);
  const [loading, setLoading] = useState(true);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const [conflict, setConflict] = useState(false);
  const [notice, setNotice] = useState('');
  const [validation, setValidation] = useState<ValidationResult | null>(null);
  const [plan, setPlan] = useState<ExecutionPlan | null>(null);
  const current = useRef(draft); current.current = draft;
  const generation = useRef(0);
  const clearAnalysis = () => { setValidation(null); setPlan(null); };
  const fail = (err: unknown) => {
    setError(messageOf(err));
    if (err instanceof ApiError) {
      setConflict(err.status === 409);
      if (Array.isArray(err.details)) setValidation({ valid: false, errors: err.details, warnings: [] });
    }
  };
  const reload = useCallback(async () => {
    const request = ++generation.current;
    setLoading(true); setError('');
    try {
      const [list, refs, kinds] = await Promise.all([api.workflows(), api.connections(), api.nodeTypes()]);
      if (request !== generation.current) return;
      setWorkflows(list); setConnections(refs); setNodeTypes(kinds);
      if (!current.current && list[0]) { setDraft(list[0]); setSaved(list[0]); }
    } catch (err) { if (request === generation.current) setError(messageOf(err)); }
    finally { if (request === generation.current) setLoading(false); }
  }, []);
  useEffect(() => { void reload(); return () => { generation.current++; }; }, [reload]);
  useEffect(() => {
    if (!isDirty(draft, saved)) return;
    const warn = (event: BeforeUnloadEvent) => { event.preventDefault(); event.returnValue = ''; };
    window.addEventListener('beforeunload', warn);
    return () => window.removeEventListener('beforeunload', warn);
  }, [draft, saved]);
  const select = async (id: string) => {
    setBusy(true); setError(''); setNotice('');
    try { const next = await api.workflow(id); setDraft(next); setSaved(next); setConflict(false); clearAnalysis(); }
    catch (err) { fail(err); }
    finally { setBusy(false); }
  };
  const create = () => {
    const first = makeNode('manual_trigger');
    setDraft({ id: crypto.randomUUID(), name: '새 워크플로', description: '', revision: 0, nodes: [first], edges: [], settings: { sparkConnectionId: connections.find(c => c.kind === 'spark')?.id || '' } });
    setSaved(null); setError(''); setNotice('새 초안 · 저장 전에는 실행되지 않습니다.'); setConflict(false); clearAnalysis();
  };
  const edit = (next: Workflow) => { setDraft(next); setNotice(''); clearAnalysis(); };
  const save = async () => {
    if (!draft || busy) return;
    if (!draft.name.trim()) { setError('워크플로 이름을 입력하세요.'); return; }
    setBusy(true); setError('');
    try {
      const next = await api.saveWorkflow(draft, saved !== null);
      setSaved(next); setDraft(next); setConflict(false); clearAnalysis();
      setWorkflows(list => [next, ...list.filter(w => w.id !== next.id)]);
      setNotice(`리비전 ${next.revision} 저장 완료 · 실행 전 상태입니다.`);
    } catch (err) { fail(err); }
    finally { setBusy(false); }
  };
  const remove = async () => {
    if (!draft || busy) return;
    setBusy(true); setError('');
    try {
      if (saved) await api.deleteWorkflow(saved.id);
      setWorkflows(list => list.filter(w => w.id !== draft.id)); setDraft(null); setSaved(null); clearAnalysis(); setNotice('워크플로를 삭제했습니다. 실행 이력은 서버 정책에 따릅니다.');
    } catch (err) { fail(err); }
    finally { setBusy(false); }
  };
  const validate = async () => {
    if (!draft) return;
    setBusy(true); setError('');
    try { setValidation(await api.validate(draft)); } catch (err) { fail(err); } finally { setBusy(false); }
  };
  const compile = async () => {
    if (!draft) return;
    setBusy(true); setError(''); setPlan(null);
    try { setPlan(await api.compile(draft)); } catch (err) { fail(err); } finally { setBusy(false); }
  };
  const saveConnection = async (value: ConnectionDefinition) => {
    await api.saveConnection(value, connections.some(c => c.id === value.id));
    setConnections(await api.connections()); clearAnalysis();
  };
  const deleteConnection = async (id: string) => {
    await api.deleteConnection(id); setConnections(await api.connections()); clearAnalysis();
  };
  return { workflows, connections, nodeTypes, draft, saved, loading, busy, error, conflict, notice, validation, plan, reload, select, create, edit, save, remove, validate, compile, saveConnection, deleteConnection };
}