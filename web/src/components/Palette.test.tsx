import { fireEvent, render, screen } from '@testing-library/react';
import { expect, it, vi } from 'vitest';
import { Palette } from './Palette';
it('searches server registry metadata and actually requests the selected kind', () => {
  const onAdd = vi.fn();
  render(<Palette nodeTypes={[{ kind: 'jdbc_source', title: 'RDB 테이블', description: 'DB 읽기', category: 'source', strategyId: 'jdbc' }, { kind: 'sample_source', title: '샘플 범위', description: '실제 Spark', category: 'source', strategyId: 'range' }]} onAdd={onAdd} disabled={false} />);
  fireEvent.change(screen.getByLabelText('노드 검색'), { target: { value: 'jdbc' } });
  expect(screen.queryByRole('button', { name: /샘플 범위 추가/ })).not.toBeInTheDocument();
  fireEvent.click(screen.getByRole('button', { name: 'RDB 테이블 추가' }));
  expect(onAdd).toHaveBeenCalledWith('jdbc_source');
});