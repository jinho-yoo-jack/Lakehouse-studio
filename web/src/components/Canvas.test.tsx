import { render, waitFor } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { Canvas } from './Canvas';
import { fixtureWorkflow } from '../test/fixtures';
import type { Workflow } from '../types';

afterEach(() => vi.unstubAllGlobals());

it('reserves source and target classes exclusively for real connection handles', async () => {
  vi.stubGlobal('ResizeObserver', class {
    observe() {}
    unobserve() {}
    disconnect() {}
  });
  const workflow: Workflow = {
    ...fixtureWorkflow,
    nodes: [
      ...fixtureWorkflow.nodes,
      { id: 'sample', kind: 'sample_source', label: 'Sample', position: { x: 300, y: 0 }, config: { start: 0, end: 10, partitions: 1 } },
      { id: 'jdbc', kind: 'jdbc_source', label: 'JDBC', position: { x: 300, y: 200 }, config: { connectionId: 'db', table: 'orders' } },
    ],
  };
  const { container } = render(<Canvas workflow={workflow} selected={null} disabled={false} onChange={vi.fn()} onSelect={vi.fn()} onAdd={vi.fn()} listMode={false} />);
  await waitFor(() => expect(container.querySelectorAll('.react-flow__node')).toHaveLength(3));
  for (const id of ['sample', 'jdbc']) {
    const node = container.querySelector(`.react-flow__node[data-id="${id}"]`)!;
    // React Flow measures every .source/.target descendant, not just .react-flow__handle.
    const sources = node.querySelectorAll('.source');
    expect(sources, id).toHaveLength(1);
    expect(sources[0]).toHaveClass('react-flow__handle');
    expect(sources[0]).toHaveAttribute('data-handlepos', 'right');
    const targets = node.querySelectorAll('.target');
    expect(targets, id).toHaveLength(1);
    expect(targets[0]).toHaveAttribute('data-handlepos', 'left');
  }
});
