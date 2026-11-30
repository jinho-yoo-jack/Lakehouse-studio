import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { expect, it, vi } from 'vitest';
import { ConnectionForm } from './ConnectionForm';
import type { ConnectionDefinition } from '../types';

const pg: ConnectionDefinition = { id: 'pg', name: 'Postgres', kind: 'postgres', endpoint: 'jdbc:postgresql://localhost:5432/db', config: { user: 'reader' }, secretRefs: {} };
it('rejects plaintext secrets and submits environment reference names only', async () => {
  const onSave = vi.fn().mockResolvedValue(undefined);
  render(<ConnectionForm initial={pg} connections={[]} onSave={onSave} onCancel={() => {}} />);
  fireEvent.change(screen.getByLabelText('비밀번호 환경변수 REF'), { target: { value: 'raw-password' } });
  fireEvent.click(screen.getByRole('button', { name: '연결 저장' }));
  expect(onSave).not.toHaveBeenCalled();
  expect(await screen.findByRole('alert')).toHaveTextContent('LH_SECRET_');
  fireEvent.change(screen.getByLabelText('비밀번호 환경변수 REF'), { target: { value: 'LH_SECRET_PG_PASSWORD' } });
  fireEvent.click(screen.getByRole('button', { name: '연결 저장' }));
  await waitFor(() => expect(onSave).toHaveBeenCalledWith({ ...pg, secretRefs: { password: 'LH_SECRET_PG_PASSWORD' } }));
});