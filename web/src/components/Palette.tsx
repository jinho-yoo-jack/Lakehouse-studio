import type { NodeKind, NodeTypeInfo } from '../types';
import { useState } from 'react';
import { Plus, Search } from 'lucide-react';
import { catalog } from '../catalog';
const categories: Record<string, string> = { source: '데이터 소스', trigger: '시작', transform: '변환', sink: '출력', output: '출력', validation: '검증', verify: '검증', verification: '검증', control: '시작' };

export function Palette({ nodeTypes, onAdd, disabled }: { nodeTypes: NodeTypeInfo[]; onAdd: (kind: NodeKind) => void; disabled: boolean }) {
  const [query, setQuery] = useState('');
  const available = nodeTypes.filter(n => n.kind in catalog);
  const filtered = available.filter(n => `${n.title} ${n.description} ${n.kind} ${n.strategyId || ''}`.toLowerCase().includes(query.toLowerCase()));
  const groups = [...new Set(filtered.map(n => n.category))];
  return <section className="palette" aria-label="노드 라이브러리">
    <div className="search-box"><Search size={16} aria-hidden="true" /><input aria-label="노드 검색" placeholder="노드 검색…" value={query} onChange={e => setQuery(e.target.value)} /></div>
    <p className="hint palette-hint">클릭해서 추가한 뒤 포트를 연결하세요.</p>
    {groups.map(category => <div className="palette-group" key={category}><h3>{categories[category] || category}</h3>{filtered.filter(n => n.category === category).map(meta => {
      const local = catalog[meta.kind], Icon = local.icon;
      return <button key={meta.kind} className="palette-item" disabled={disabled} aria-label={`${meta.title} 추가`} onClick={() => onAdd(meta.kind)} draggable={!disabled} onDragStart={e => { e.dataTransfer.setData('application/lakehouse-node', meta.kind); e.dataTransfer.effectAllowed = 'move'; }}>
        <span className={`node-icon ${local.tone}`}><Icon size={18} aria-hidden="true" /></span>
        <span className="palette-copy"><strong>{meta.title}</strong><span>{meta.description}</span>{meta.strategyId && <code>{meta.strategyId}</code>}</span><Plus className="add-indicator" size={15} />
      </button>;
    })}</div>)}
    {!filtered.length && <p className="empty-inline">{nodeTypes.length ? '검색 결과가 없습니다.' : '서버에서 노드 목록을 불러오면 여기에 표시됩니다.'}</p>}
  </section>;
}