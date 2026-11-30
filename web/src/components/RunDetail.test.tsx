import { render, screen } from '@testing-library/react';
import { expect, it } from 'vitest';
import { PlanDetail, RunDetail } from './RunDetail';
it('renders actual preview values, errors and cooperative cancellation without success', () => {
  render(<RunDetail run={{ id: 'run', workflowId: 'wf', workflowName: '테스트', revision: 2, status: 'cancel_requested', createdAt: '2026-01-01T00:00:00Z', events: [{ at: '2026-01-01T00:00:01Z', nodeId: 'a', status: 'running', message: '원격 쿼리 실행 중' }], result: { preview: { columns: ['id'], rows: [[42]] }, checks: [] }, error: 'upstream unavailable' }} />);
  expect(screen.getByText('취소 요청됨')).toBeInTheDocument();
  expect(screen.getByText('42')).toBeInTheDocument();
  expect(screen.getByText('원격 쿼리 실행 중')).toBeInTheDocument();
  expect(screen.getByRole('alert')).toHaveTextContent('upstream unavailable');
  expect(screen.queryByText('성공')).not.toBeInTheDocument();
});
it('renders generic strategy operations without assuming built-in operation names', () => {
  render(<PlanDetail plan={{ workflowId: 'wf', revision: 2, sparkConnectionId: 'spark', requiresWrite: false, steps: [{ nodeId: 'a', label: '사용자 소스', operation: { kind: 'source', strategy: 'custom-source-v2', config: { table: 't' } } }], sql: ['SELECT 1'], warnings: [] }} />);
  expect(screen.getByText('custom-source-v2')).toBeInTheDocument();
  expect(screen.getByText('SELECT 1')).toBeInTheDocument();
  expect(screen.getByText(/실행된 결과가 아닙니다/)).toBeInTheDocument();
});