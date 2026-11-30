import type { Workflow } from '../types';
export const fixtureWorkflow: Workflow = {
  id: 'wf', name: '샘플 범위 조회', description: '테스트용 API 데이터', revision: 3,
  settings: { sparkConnectionId: 'spark' },
  nodes: [{ id: 'start', kind: 'manual_trigger', label: '시작', position: { x: 0, y: 0 }, config: {} }], edges: [],
};