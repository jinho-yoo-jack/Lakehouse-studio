import { useState } from 'react';
import { ArrowLeft, Database, Pencil, Plus, Shield, Trash2 } from 'lucide-react';
import type { ConnectionDefinition } from '../types';
import { ConnectionForm, connectionKinds } from './ConnectionForm';
import { Button, ErrorNotice, Modal, messageOf } from './ui';

export function ConnectionsManager({ connections, onSave, onDelete, onBack }: { connections: ConnectionDefinition[]; onSave: (value: ConnectionDefinition) => Promise<void>; onDelete: (id: string) => Promise<void>; onBack: () => void }) {
  const [editing, setEditing] = useState<ConnectionDefinition | null>(null);
  const [deleting, setDeleting] = useState<ConnectionDefinition | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const remove = async () => {
    if (!deleting) return; setBusy(true); setError('');
    try { await onDelete(deleting.id); setDeleting(null); } catch (err) { setError(messageOf(err)); } finally { setBusy(false); }
  };
  return <section className="connections-page">
    <Button variant="ghost" onClick={onBack}><ArrowLeft size={17} />워크플로로 돌아가기</Button>
    <div className="connections-heading"><div><span className="overline">INFRASTRUCTURE</span><h1>연결 관리</h1><p>실행 환경을 정의하고 워크플로에서 재사용하세요.</p></div><Button variant="primary" onClick={() => setEditing({ id: crypto.randomUUID(), name: '', kind: 'spark', endpoint: '', config: {}, secretRefs: {} })}><Plus size={17} />연결 추가</Button></div>
    <div className="security-note"><Shield size={20} /><p>비밀번호나 키는 저장하지 않습니다. <code>LH_SECRET_*</code> 환경변수 이름만 참조합니다. 아래 목록은 연결 정의이며 정상 접속을 뜻하지 않습니다.</p></div>
    <div className="connection-list">{connections.map(connection => <article className="connection-row" key={connection.id}><span className="node-icon node-tone-source"><Database size={21} /></span><div className="connection-info"><h2>{connection.name}</h2><p>{connectionKinds[connection.kind]} <span>· 미확인</span></p><code>{connection.endpoint}</code></div><div className="connection-ref-count">{Object.keys(connection.secretRefs).length}개 비밀 REF</div><div className="button-group"><Button variant="ghost" aria-label={`${connection.name} 편집`} onClick={() => setEditing(connection)}><Pencil size={17} /></Button><Button variant="ghost" aria-label={`${connection.name} 삭제`} onClick={() => { setDeleting(connection); setError(''); }}><Trash2 size={17} /></Button></div></article>)}</div>
    {!connections.length && <div className="empty-state"><Database size={32} /><h2>첫 연결을 등록하세요</h2><p>Spark Connect부터 등록한 후 필요한 RDB, 카탈로그, 스토리지를 추가하세요.</p></div>}
    {editing && <Modal title={connections.some(c => c.id === editing.id) ? '연결 편집' : '새 연결'} onClose={() => setEditing(null)}><ConnectionForm key={editing.id} initial={editing} connections={connections} onCancel={() => setEditing(null)} onSave={async value => { await onSave(value); setEditing(null); }} /></Modal>}
    {deleting && <Modal title="연결을 삭제할까요?" busy={busy} onClose={() => setDeleting(null)}><div className="modal-content"><p><strong>{deleting.name}</strong> 연결 정의를 삭제합니다. 사용하는 워크플로는 재설정 전까지 실행할 수 없습니다. 원격 데이터는 삭제하지 않습니다.</p>{error && <ErrorNotice message={error} />}<div className="dialog-actions"><Button disabled={busy} onClick={() => setDeleting(null)}>유지</Button><Button variant="danger" disabled={busy} onClick={() => void remove()}>연결 삭제</Button></div></div></Modal>}
  </section>;
}