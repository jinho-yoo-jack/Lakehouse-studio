import { useEffect, useId, useRef, type ButtonHTMLAttributes, type InputHTMLAttributes, type ReactNode } from 'react';
import { AlertCircle, X } from 'lucide-react';
import type { ConnectionDefinition, RunStatus } from '../types';

export function Button({ variant = 'secondary', className = '', ...props }: ButtonHTMLAttributes<HTMLButtonElement> & { variant?: 'primary' | 'secondary' | 'ghost' | 'danger' }) {
  return <button type="button" className={`button ${variant} ${className}`} {...props} />;
}
export function Field({ label, hint, ...props }: InputHTMLAttributes<HTMLInputElement> & { label: string; hint?: string }) {
  const id = useId();
  return <div className="field"><label htmlFor={id}>{label}</label><input id={id} {...props} aria-describedby={hint ? `${id}-hint` : undefined} />{hint && <p id={`${id}-hint`} className="hint">{hint}</p>}</div>;
}
export function SelectField({ label, value, onChange, children, hint, disabled }: { label: string; value: string; onChange: (value: string) => void; children: ReactNode; hint?: string; disabled?: boolean }) {
  const id = useId();
  return <div className="field"><label htmlFor={id}>{label}</label><select id={id} value={value} onChange={e => onChange(e.target.value)} disabled={disabled} aria-describedby={hint ? `${id}-hint` : undefined}>{children}</select>{hint && <p id={`${id}-hint`} className="hint">{hint}</p>}</div>;
}
export function ConnectionSelect({ label, value, kinds, connections, onChange, optional }: { label: string; value: string; kinds: string[]; connections: ConnectionDefinition[]; onChange: (id: string) => void; optional?: boolean }) {
  const available = connections.filter(c => kinds.includes(c.kind));
  return <SelectField label={label} value={value} onChange={onChange} hint={available.length ? undefined : '연결 관리에서 연결 정의를 먼저 등록하세요.'}>
    <option value="">{optional ? '사용하지 않음' : '연결 선택'}</option>
    {value && !available.some(c => c.id === value) && <option value={value}>찾을 수 없는 연결: {value}</option>}
    {available.map(c => <option key={c.id} value={c.id}>{c.name}</option>)}
  </SelectField>;
}
export function ErrorNotice({ message, children }: { message: string; children?: ReactNode }) {
  return <div className="error-notice" role="alert"><AlertCircle size={18} aria-hidden="true" /><div><p>{message}</p>{children}</div></div>;
}
export function Modal({ title, children, onClose, busy = false }: { title: string; children: ReactNode; onClose: () => void; busy?: boolean }) {
  const ref = useRef<HTMLDialogElement>(null);
  const titleId = useId();
  useEffect(() => {
    const dialog = ref.current!;
    const previous = document.activeElement as HTMLElement | null;
    if (dialog.showModal) dialog.showModal(); else dialog.setAttribute('open', '');
    return () => { dialog.close?.(); previous?.focus(); };
  }, []);
  return <dialog ref={ref} className="modal" aria-labelledby={titleId} onCancel={e => { e.preventDefault(); if (!busy) onClose(); }}>
    <div className="panel-heading"><h2 id={titleId}>{title}</h2><Button variant="ghost" aria-label="대화상자 닫기" onClick={onClose} disabled={busy}><X size={20} /></Button></div>
    {children}
  </dialog>;
}
export const statusLabels: Record<RunStatus, string> = { queued: '대기 중', running: '실행 중', succeeded: '성공', failed: '실패', cancel_requested: '취소 요청됨', cancelled: '취소됨', interrupted: '중단됨' };
export function StatusBadge({ status }: { status: RunStatus }) { return <span className={`status-badge ${status}`}>{statusLabels[status] || status}</span>; }
export function messageOf(error: unknown) { return error instanceof Error ? error.message : '요청을 처리하지 못했습니다.'; }