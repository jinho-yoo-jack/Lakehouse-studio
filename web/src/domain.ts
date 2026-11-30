import type { Workflow, WorkflowNode } from './types';
import { catalog, defaults } from './catalog';

export function isDirty(draft: Workflow | null, saved: Workflow | null): boolean {
  return draft !== null && JSON.stringify(draft) !== JSON.stringify(saved);
}
export function removeNode(workflow: Workflow, nodeId: string): Workflow {
  return { ...workflow, nodes: workflow.nodes.filter(n => n.id !== nodeId), edges: workflow.edges.filter(e => e.source !== nodeId && e.target !== nodeId) };
}
export function runDisabledReason(draft: Workflow | null, saved: Workflow | null): string {
  if (!draft || !saved) return '워크플로를 먼저 저장하세요.';
  if (isDirty(draft, saved)) return '변경 사항을 저장한 뒤 실행하세요.';
  return '';
}
export function makeNode(kind: WorkflowNode['kind']): WorkflowNode {
  return { id: crypto.randomUUID(), kind, label: catalog[kind].title, position: { x: 80, y: 180 }, config: structuredClone(defaults[kind]) };
}

export function initialViewport(workflow: Workflow) {
  const entry = workflow.nodes.find(node => node.kind === 'manual_trigger') || workflow.nodes[0];
  return { x: 40 - (entry?.position.x ?? 0), y: 110 - (entry?.position.y ?? 0), zoom: 1 };
}

export function linkNodes(workflow: Workflow, source: string, target: string, handle?: string | null): Workflow {
  const targetNode = workflow.nodes.find(n => n.id === target);
  if (!targetNode || !workflow.nodes.some(n => n.id === source)) throw new Error('연결할 노드를 찾을 수 없습니다.');
  if (source === target) throw new Error('자기 자신에게 연결할 수 없습니다.');
  if (targetNode.kind === 'manual_trigger') throw new Error('시작 노드는 입력을 받을 수 없습니다.');
  const targetHandle = targetNode.kind === 'join' ? handle || 'left' : null;
  const seen = new Set<string>();
  const visit = (id: string): boolean => {
    if (id === source) return true;
    if (seen.has(id)) return false;
    seen.add(id);
    return workflow.edges.filter(e => e.source === id).some(e => visit(e.target));
  };
  if (visit(target)) throw new Error('순환 연결은 만들 수 없습니다. 데이터는 한 방향으로 흘러야 합니다.');
  const remaining = workflow.edges.filter(e => !(e.target === target && (e.targetHandle || null) === targetHandle));
  return { ...workflow, edges: [...remaining, { id: crypto.randomUUID(), source, target, targetHandle }] };
}