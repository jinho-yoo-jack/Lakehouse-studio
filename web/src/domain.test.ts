import { describe, expect, it } from 'vitest';
import { initialViewport, isDirty, linkNodes, makeNode, removeNode, runDisabledReason } from './domain';
import { nodeKinds, type Workflow } from './types';

export const workflow: Workflow = {
  id: 'wf', name: '테스트 파이프라인', description: '', revision: 3, settings: { sparkConnectionId: 'spark' },
  nodes: [
    { id: 'trigger', kind: 'manual_trigger', label: '시작', position: { x: 0, y: 0 }, config: {} },
    { id: 'range', kind: 'sample_source', label: '범위', position: { x: 200, y: 0 }, config: { start: 0, end: 100, partitions: 1 } },
    { id: 'preview', kind: 'preview', label: '미리보기', position: { x: 400, y: 0 }, config: { limit: 20 } },
  ],
  edges: [{ id: 'a', source: 'trigger', target: 'range' }, { id: 'b', source: 'range', target: 'preview' }],
};

describe('saved-revision guard', () => {
  it('refuses new and changed drafts but allows an exact saved revision', () => {
    expect(runDisabledReason(workflow, null)).toContain('저장');
    const changed = { ...workflow, name: '변경됨' };
    expect(isDirty(changed, workflow)).toBe(true);
    expect(runDisabledReason(changed, workflow)).toContain('저장');
    expect(runDisabledReason(workflow, structuredClone(workflow))).toBe('');
  });
  it('removes incident edges without mutating the saved graph', () => {
    const next = removeNode(workflow, 'range');
    expect(next.nodes.map(n => n.id)).toEqual(['trigger', 'preview']);
    expect(next.edges).toEqual([]);
    expect(workflow.nodes).toHaveLength(3);
    expect(isDirty(next, workflow)).toBe(true);
  });
});

it('creates independent editable nodes for every contracted kind', () => {
  for (const kind of nodeKinds) {
    const a = makeNode(kind), b = makeNode(kind);
    expect(a.kind).toBe(kind);
    expect(a.id).not.toBe(b.id);
    expect(a.config).not.toBe(b.config);
  }
  expect(makeNode('join').config).toMatchObject({ joinType: 'inner', on: [{ left: 'id', right: 'id' }] });
  expect(makeNode('jdbc_source').config).not.toHaveProperty('numPartitions');
});

it('connects explicit join ports, replaces occupied ports, and rejects cycles', () => {
  const join = { ...makeNode('join'), id: 'join' };
  const base = { ...workflow, nodes: [...workflow.nodes, join] };
  const left = linkNodes(base, 'range', 'join', 'left');
  const both = linkNodes(left, 'trigger', 'join', 'right');
  expect(both.edges.filter(e => e.target === 'join').map(e => e.targetHandle)).toEqual(['left', 'right']);
  const replaced = linkNodes(both, 'preview', 'join', 'left');
  expect(replaced.edges.filter(e => e.target === 'join')).toHaveLength(2);
  expect(replaced.edges.find(e => e.targetHandle === 'left')?.source).toBe('preview');
  expect(() => linkNodes(replaced, 'join', 'range')).toThrow('순환');
  expect(() => linkNodes(base, 'join', 'join')).toThrow();
});

it('starts long workflows at readable scale rather than shrinking all nodes', () => {
  const shifted = { ...workflow, nodes: workflow.nodes.map(node => ({ ...node, position: { x: node.position.x + 2000, y: node.position.y + 500 } })) };
  const viewport = initialViewport(shifted);
  expect(viewport.zoom).toBe(1);
  expect(viewport.x + shifted.nodes[0].position.x).toBe(40);
  expect(viewport.y + shifted.nodes[0].position.y).toBe(110);
});