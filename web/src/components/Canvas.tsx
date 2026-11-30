import { memo, useEffect, useRef, useState } from 'react';
import { Background, BackgroundVariant, Controls, Handle, MarkerType, Position, ReactFlow, useEdgesState, useNodesState, type Edge, type Node, type NodeProps, type ReactFlowInstance } from '@xyflow/react';
import { ArrowDown, Layers3 } from 'lucide-react';
import type { NodeKind, Workflow, WorkflowNode } from '../types';
import { nodeKinds } from '../types';
import { catalog } from '../catalog';
import { initialViewport, linkNodes } from '../domain';
import { Button, ErrorNotice, messageOf } from './ui';

type CanvasNode = Node<{ model: WorkflowNode }, 'workflow'>;
const WorkflowCard = memo(function WorkflowCard({ data, selected }: NodeProps<CanvasNode>) {
  const node = data.model, meta = catalog[node.kind], Icon = meta?.icon || Layers3;
  return <div className={`workflow-node ${selected ? 'is-selected' : ''}`}>
    {node.kind !== 'manual_trigger' && (node.kind === 'join' ? <><Handle type="target" position={Position.Left} id="left" style={{ top: 30 }} aria-label="왼쪽 입력" /><Handle type="target" position={Position.Left} id="right" style={{ top: 66 }} aria-label="오른쪽 입력" /><span className="port-label left">L</span><span className="port-label right">R</span></> : <Handle type="target" position={Position.Left} aria-label="입력 포트" />)}
    <div className="node-card-head"><span className={`node-icon ${meta?.tone || 'neutral'}`}><Icon size={20} /></span><span><strong title={node.label}>{node.label}</strong><span className="node-category">{meta?.category || node.kind}</span></span></div>
    <div className="node-summary">{summary(node)}</div>
    {!['preview', 'trino_check'].includes(node.kind) && <Handle type="source" position={Position.Right} aria-label="출력 포트" />}
  </div>;
});
const nodeTypes = { workflow: WorkflowCard };
function summary(node: WorkflowNode) {
  const c = node.config;
  switch (node.kind) {
    case 'manual_trigger': return '수동 실행';
    case 'sample_source': return `${c.start} → ${c.end} · Spark range`;
    case 'jdbc_source': case 'iceberg_sink': case 'trino_check': return String(c.table || '테이블을 설정하세요');
    case 'filter': return `${c.column || '열 선택'} ${c.operator || ''} ${c.value ?? 'NULL'}`;
    case 'select': return `${Array.isArray(c.columns) ? c.columns.length : 0}개 열 선택`;
    case 'aggregate': return `${Array.isArray(c.aggregations) ? c.aggregations.length : 0}개 집계`;
    case 'join': return `${c.joinType} · left + right`;
    case 'preview': return `최대 ${c.limit}행 · 실제 결과`;
    default: return node.kind;
  }
}
export function StepList({ workflow, selected, onSelect }: { workflow: Workflow; selected: string | null; onSelect: (id: string) => void }) {
  return <ol className="step-list" aria-label="워크플로 단계 목록">{workflow.nodes.map((node, index) => {
    const meta = catalog[node.kind], Icon = meta?.icon || Layers3;
    const inputs = workflow.edges.filter(e => e.target === node.id);
    return <li key={node.id}><Button className={`step-card ${selected === node.id ? 'is-selected' : ''}`} onClick={() => onSelect(node.id)}><span className="step-number">{index + 1}</span><span className={`node-icon ${meta?.tone || 'neutral'}`}><Icon size={20} /></span><span className="step-copy"><strong>{node.label}</strong><span>{summary(node)}</span></span></Button><div className="step-inputs">{inputs.length ? inputs.map(edge => <span key={edge.id}><ArrowDown size={13} />{workflow.nodes.find(n => n.id === edge.source)?.label}{edge.targetHandle ? ` (${edge.targetHandle})` : ''}</span>) : <span>{node.kind === 'manual_trigger' ? '워크플로 시작' : '입력 연결 없음'}</span>}</div></li>;
  })}{workflow.nodes.length === 0 && <li className="empty-inline">노드 라이브러리에서 첫 노드를 추가하세요.</li>}</ol>;
}
export interface CanvasProps { workflow: Workflow; selected: string | null; disabled: boolean; onChange: (workflow: Workflow) => void; onSelect: (id: string | null) => void; onAdd: (kind: NodeKind, position?: { x: number; y: number }) => void; listMode: boolean }
export function Canvas({ workflow, selected, disabled, onChange, onSelect, onAdd, listMode }: CanvasProps) {
  const [nodes, setNodes, onNodesChange] = useNodesState<CanvasNode>([]);
  const [edges, setEdges, onEdgesChange] = useEdgesState<Edge>([]);
  const instance = useRef<ReactFlowInstance<CanvasNode> | null>(null);
  const [error, setError] = useState('');
  useEffect(() => {
    const node = workflow.nodes.find(item => item.id === selected);
    if (node && instance.current) void instance.current.setCenter(node.position.x + 120, node.position.y + 54, { zoom: 1, duration: 0 });
  }, [selected, workflow.id]);
  useEffect(() => { setNodes(workflow.nodes.map(node => ({ id: node.id, type: 'workflow', position: node.position, data: { model: node }, selected: node.id === selected }))); }, [workflow.nodes, selected, setNodes]);
  useEffect(() => { setEdges(workflow.edges.map(edge => ({ ...edge, type: 'smoothstep', markerEnd: { type: MarkerType.ArrowClosed, width: 16, height: 16 }, label: edge.targetHandle || undefined }))); }, [workflow.edges, setEdges]);
  if (listMode) return <div className="canvas-list"><div className="list-intro"><h2>워크플로 단계</h2><p>단계를 선택해 설정하고 입력 노드를 연결하세요. 실행 순서는 연결 관계로 결정됩니다.</p></div><StepList workflow={workflow} selected={selected} onSelect={onSelect} /></div>;
  return <div className="canvas" onDragOver={e => { e.preventDefault(); e.dataTransfer.dropEffect = 'move'; }} onDrop={e => { e.preventDefault(); if (disabled) return; const kind = e.dataTransfer.getData('application/lakehouse-node') as NodeKind; if (nodeKinds.includes(kind) && instance.current) onAdd(kind, instance.current.screenToFlowPosition({ x: e.clientX, y: e.clientY })); }}>
    {error && <div className="canvas-error"><ErrorNotice message={error}><Button variant="ghost" onClick={() => setError('')}>닫기</Button></ErrorNotice></div>}
    <ReactFlow<CanvasNode> nodes={nodes} edges={edges} nodeTypes={nodeTypes} onNodesChange={onNodesChange} onEdgesChange={onEdgesChange}
      onInit={flow => { instance.current = flow; }} onNodeClick={(_, node) => onSelect(node.id)} onPaneClick={() => onSelect(null)}
      onNodeDragStop={(_, moved) => onChange({ ...workflow, nodes: workflow.nodes.map(node => node.id === moved.id ? { ...node, position: moved.position } : node) })}
      onConnect={edge => { if (disabled) return; try { onChange(linkNodes(workflow, edge.source, edge.target, edge.targetHandle)); setError(''); } catch (err) { setError(messageOf(err)); } }}
      onDelete={({ nodes: removed, edges: removedEdges }) => { if (disabled) return; const ids = new Set(removed.map(n => n.id)); const edgeIds = new Set(removedEdges.map(e => e.id)); onChange({ ...workflow, nodes: workflow.nodes.filter(n => !ids.has(n.id)), edges: workflow.edges.filter(e => !ids.has(e.source) && !ids.has(e.target) && !edgeIds.has(e.id)) }); }}
      nodesDraggable={!disabled} nodesConnectable={!disabled} deleteKeyCode={disabled ? null : ['Backspace', 'Delete']} defaultViewport={initialViewport(workflow)} fitViewOptions={{ padding: 0.22, maxZoom: 1 }} minZoom={0.3} maxZoom={1.75} forceColorMode="dark" attributionPosition="bottom-right"
      ariaLabelConfig={{ 'controls.zoomIn.ariaLabel': '확대', 'controls.zoomOut.ariaLabel': '축소', 'controls.fitView.ariaLabel': '전체 보기', 'controls.interactive.ariaLabel': '상호작용 전환' }}>
      <Background variant={BackgroundVariant.Dots} gap={24} size={1} color="#343D49" /><Controls showInteractive={false} />
    </ReactFlow>
    <div className="canvas-hint">포트를 드래그해 연결 · 노드를 선택해 설정 · Delete로 삭제</div>
  </div>;
}