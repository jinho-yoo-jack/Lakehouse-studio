import { useState } from 'react';
import { fireEvent, render, screen } from '@testing-library/react';
import { expect, it } from 'vitest';
import { Inspector } from './Inspector';
import { fixtureWorkflow as wf } from '../test/fixtures';
import { makeNode } from '../domain';

it('connects and disconnects through accessible selects and removes a node', () => {
  const source = { ...makeNode('sample_source'), id: 'source' }, preview = { ...makeNode('preview'), id: 'preview' };
  function Harness() {
    const [value, setValue] = useState({ ...wf, nodes: [...wf.nodes, source, preview] });
    return <><Inspector workflow={value} selected="preview" connections={[]} disabled={false} onChange={setValue} onClose={() => {}} /><output data-testid="graph">{JSON.stringify(value)}</output></>;
  }
  render(<Harness />);
  fireEvent.change(screen.getByLabelText('입력 노드'), { target: { value: 'source' } });
  expect(JSON.parse(screen.getByTestId('graph').textContent!).edges[0]).toMatchObject({ source: 'source', target: 'preview' });
  fireEvent.change(screen.getByLabelText('입력 노드'), { target: { value: '' } });
  expect(JSON.parse(screen.getByTestId('graph').textContent!).edges).toEqual([]);
  fireEvent.click(screen.getByRole('button', { name: '노드 삭제' }));
  expect(JSON.parse(screen.getByTestId('graph').textContent!).nodes).toHaveLength(2);
});