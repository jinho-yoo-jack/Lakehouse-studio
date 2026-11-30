import { useState } from 'react';
import { fireEvent, render, screen } from '@testing-library/react';
import { expect, it } from 'vitest';
import { NodeFields } from './NodeFields';
import { makeNode } from '../domain';
import { nodeKinds, type NodeKind } from '../types';

function Harness({ kind }: { kind: NodeKind }) {
  const [node, setNode] = useState(() => makeNode(kind));
  return <><NodeFields node={node} connections={[]} onChange={setNode} /><output data-testid="config">{JSON.stringify(node.config)}</output></>;
}
const config = () => JSON.parse(screen.getByTestId('config').textContent!);

it('edits a typed filter scalar without SQL', () => {
  render(<Harness kind="filter" />);
  fireEvent.change(screen.getByLabelText('조건 열'), { target: { value: 'amount' } });
  fireEvent.change(screen.getByLabelText('비교 연산'), { target: { value: 'gt' } });
  fireEvent.change(screen.getByLabelText('비교 값'), { target: { value: '42' } });
  expect(config()).toEqual({ column: 'amount', operator: 'gt', value: 42 });
});
it('enables all JDBC partition options together and removes them together', () => {
  render(<Harness kind="jdbc_source" />);
  fireEvent.click(screen.getByLabelText('병렬 읽기 사용'));
  fireEvent.change(screen.getByLabelText('분할 열'), { target: { value: 'order_id' } });
  expect(config()).toMatchObject({ partitionColumn: 'order_id', lowerBound: 0, upperBound: 1000, numPartitions: 4 });
  fireEvent.click(screen.getByLabelText('병렬 읽기 사용'));
  expect(config()).not.toHaveProperty('partitionColumn');
  expect(config()).not.toHaveProperty('numPartitions');
});
it('adds structured select mappings and join keys', () => {
  const { unmount } = render(<Harness kind="select" />);
  fireEvent.click(screen.getByRole('button', { name: '열 추가' }));
  fireEvent.change(screen.getByLabelText('원본 열 2'), { target: { value: 'total' } });
  fireEvent.change(screen.getByLabelText('출력 이름 2'), { target: { value: 'amount' } });
  expect(config().columns[1]).toEqual({ source: 'total', alias: 'amount' });
  unmount();
  render(<Harness kind="join" />);
  fireEvent.change(screen.getByLabelText('결합 방식'), { target: { value: 'left' } });
  fireEvent.click(screen.getByRole('button', { name: '결합 키 추가' }));
  expect(config().joinType).toBe('left');
  expect(config().on).toHaveLength(2);
});
it.each(nodeKinds)('provides readable configuration for %s', kind => {
  render(<Harness kind={kind} />);
  expect(screen.getByLabelText('노드 이름')).toBeInTheDocument();
  expect(screen.queryByLabelText('SQL')).not.toBeInTheDocument();
});