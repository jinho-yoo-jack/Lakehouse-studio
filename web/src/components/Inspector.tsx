import type { ConnectionDefinition, Workflow } from '../types';
import { useState } from 'react';
import { SlidersHorizontal, Trash2, X, Unplug } from 'lucide-react';
import { catalog } from '../catalog';
import { linkNodes, removeNode } from '../domain';
import { NodeFields } from './NodeFields';
import { Button, ConnectionSelect, ErrorNotice, Field, SelectField, messageOf } from './ui';
export interface InspectorProps { workflow: Workflow; selected: string | null; connections: ConnectionDefinition[]; disabled: boolean; onChange: (value: Workflow) => void; onClose: () => void }
export function Inspector({ workflow, selected, connections, disabled, onChange, onClose }: InspectorProps) {
  const node = workflow.nodes.find(n => n.id === selected);
  const [error, setError] = useState('');
  const updateNode = (next: NonNullable<typeof node>) => onChange({ ...workflow, nodes: workflow.nodes.map(n => n.id === next.id ? next : n) });
  const input = (handle: string | null, label: string) => {
    const edge = workflow.edges.find(e => e.target === node!.id && (e.targetHandle || null) === handle);
    return <SelectField label={label} value={edge?.source || ''} onChange={source => {
      setError('');
      if (!source) { onChange({ ...workflow, edges: workflow.edges.filter(e => e.id !== edge?.id) }); return; }
      try { onChange(linkNodes(workflow, source, node!.id, handle)); } catch (err) { setError(messageOf(err)); }
    }}><option value="">연결하지 않음</option>{workflow.nodes.filter(n => n.id !== node!.id).map(n => <option key={n.id} value={n.id}>{n.label}</option>)}</SelectField>;
  };
  return <aside className="inspector" aria-label="설정 패널">
    <div className="panel-heading"><h2><SlidersHorizontal size={17} />{node ? '노드 설정' : '워크플로 설정'}</h2><Button variant="ghost" onClick={onClose} aria-label="설정 패널 닫기"><X size={18} /></Button></div>
    <fieldset disabled={disabled} className="inspector-body">
      {node ? <><div className="inspector-intro"><span className={`node-icon ${catalog[node.kind]?.tone || 'neutral'}`}>{(() => { const Icon = catalog[node.kind]?.icon || SlidersHorizontal; return <Icon size={20} />; })()}</span><div><strong>{catalog[node.kind]?.title || node.kind}</strong><p className="hint">{catalog[node.kind]?.description}</p></div></div>
        <NodeFields key={node.id} node={node} connections={connections} onChange={updateNode} />
        {node.kind !== 'manual_trigger' && <section className="inspector-section"><h3>입력 연결</h3><p className="hint">드래그 없이 연결하거나 해제할 수 있습니다. 기존 입력은 교체됩니다.</p>{node.kind === 'join' ? <>{input('left', '왼쪽 입력 노드')}{input('right', '오른쪽 입력 노드')}</> : input(null, '입력 노드')}</section>}
        {error && <ErrorNotice message={error} />}
        <section className="inspector-section"><h3>출력 연결</h3>{workflow.edges.filter(e => e.source === node.id).map(edge => <div className="edge-row" key={edge.id}><span>{workflow.nodes.find(n => n.id === edge.target)?.label || edge.target}{edge.targetHandle && <code> · {edge.targetHandle}</code>}</span><Button variant="ghost" aria-label={`${edge.id} 연결 해제`} onClick={() => onChange({ ...workflow, edges: workflow.edges.filter(e => e.id !== edge.id) })}><Unplug size={16} /></Button></div>)}{!workflow.edges.some(e => e.source === node.id) && <p className="hint">출력 연결이 없습니다.</p>}</section>
        <details className="position-fields"><summary>노드 위치 / 식별자</summary><code className="identifier">{node.id}</code><div className="two-fields">{(['x', 'y'] as const).map(axis => <Field key={axis} label={`${axis.toUpperCase()} 위치`} type="number" value={node.position[axis]} onChange={e => updateNode({ ...node, position: { ...node.position, [axis]: Number(e.target.value) } })} />)}</div></details>
        <Button variant="danger" onClick={() => { onChange(removeNode(workflow, node.id)); onClose(); }}><Trash2 size={16} />노드 삭제</Button>
      </> : <><p className="callout">하나의 워크플로는 하나의 Spark 연결을 사용합니다. 연결 정의는 실행 시 실제로 확인됩니다.</p>
        <Field label="워크플로 설명" value={workflow.description} onChange={e => onChange({ ...workflow, description: e.target.value })} />
        <ConnectionSelect label="Spark 실행 연결" value={workflow.settings.sparkConnectionId} kinds={['spark']} connections={connections} onChange={sparkConnectionId => onChange({ ...workflow, settings: { ...workflow.settings, sparkConnectionId } })} />
        <ConnectionSelect label="Iceberg 카탈로그 연결" value={workflow.settings.catalogConnectionId || ''} kinds={['iceberg_rest']} connections={connections} optional onChange={catalogConnectionId => onChange({ ...workflow, settings: { ...workflow.settings, catalogConnectionId: catalogConnectionId || null } })} />
        <p className="hint">스토리지와 비밀 환경변수 REF는 연결 관리에서 설정합니다. 쓰기 노드가 있으면 카탈로그가 필요합니다.</p>
        <div className="definition"><span>워크플로 ID</span><code>{workflow.id}</code><span>기준 리비전</span><code>{workflow.revision}</code></div>
      </>}
    </fieldset>
  </aside>;
}