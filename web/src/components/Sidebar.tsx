import { Plus, Workflow as WorkflowIcon, X } from 'lucide-react';
import type { NodeKind, NodeTypeInfo, Workflow } from '../types';
import { Palette } from './Palette';
import { Button } from './ui';
interface Props { workflows: Workflow[]; draft: Workflow | null; nodeTypes: NodeTypeInfo[]; busy: boolean; onCreate: () => void; onSelect: (id: string) => void; onAdd: (kind: NodeKind) => void; onClose: () => void }
export function Sidebar({ workflows, draft, nodeTypes, busy, onCreate, onSelect, onAdd, onClose }: Props) {
  return <aside className="sidebar" aria-label="워크플로 및 노드 라이브러리">
    <div className="panel-heading"><h2>워크플로</h2><div className="button-group"><Button variant="ghost" disabled={busy} aria-label="새 워크플로" onClick={onCreate}><Plus size={18} /></Button><Button variant="ghost" className="mobile-only" onClick={onClose} aria-label="라이브러리 닫기"><X size={18} /></Button></div></div>
    <div className="workflow-list">{workflows.map(workflow => <button key={workflow.id} className={`workflow-item ${draft?.id === workflow.id ? 'active' : ''}`} onClick={() => onSelect(workflow.id)} disabled={busy}><WorkflowIcon size={16} /><span><strong>{workflow.name}</strong><span>{workflow.nodes.length}개 노드 · r{workflow.revision}</span></span></button>)}{!workflows.length && <p className="empty-inline">저장된 워크플로가 없습니다.</p>}{draft && !workflows.some(w => w.id === draft.id) && <div className="draft-list-item"><span className="draft-dot" />{draft.name}<span>새 초안</span></div>}</div>
    <div className="library-title"><h2>노드 라이브러리</h2><span>{nodeTypes.length}</span></div>
    <Palette nodeTypes={nodeTypes} disabled={busy || !draft} onAdd={onAdd} />
    <div className="sidebar-footer"><span>LOCAL WORKSPACE</span><p>연결 정의 ≠ 접속 확인</p></div>
  </aside>;
}