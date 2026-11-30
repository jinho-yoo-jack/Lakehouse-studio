import { lazy, Suspense, useState } from 'react';
import { Boxes, CheckCheck, Code2, Database, History, Layers3, List, Menu, Play, Plus, RefreshCw, Save, SlidersHorizontal, Trash2, Workflow as WorkflowIcon } from 'lucide-react';
import { setSessionToken } from './api';
import { isDirty, makeNode, runDisabledReason } from './domain';
import { useWorkspace } from './hooks/useWorkspace';
import { isActiveRun, useRuns } from './hooks/useRuns';
import { useMediaQuery } from './hooks/useMediaQuery';
import type { NodeKind } from './types';

import { Sidebar } from './components/Sidebar';
import { Inspector } from './components/Inspector';
import { ConnectionsManager } from './components/ConnectionsManager';
import { ExecutionDrawer, type DrawerTab } from './components/ExecutionDrawer';
import { PlanDetail } from './components/RunDetail';
import { Button, ErrorNotice, Field, Modal } from './components/ui';

const Canvas = lazy(() => import('./components/Canvas').then(module => ({ default: module.Canvas })));

export default function App() {
  const ws = useWorkspace(), runs = useRuns(ws.draft, ws.saved);
  const mobile = useMediaQuery('(max-width: 639px)');
  const [section, setSection] = useState<'editor' | 'connections'>('editor');
  const [selected, setSelected] = useState<string | null>(null);
  const [sidebar, setSidebar] = useState(false), [inspector, setInspector] = useState(false);
  const [listMode, setListMode] = useState(false);
  const [drawer, setDrawer] = useState(false), [tab, setTab] = useState<DrawerTab>('runs');
  const [confirmAction, setConfirmAction] = useState<{ title: string; message: string; action: () => void } | null>(null);
  const [tokenOpen, setTokenOpen] = useState(false), [token, setToken] = useState('');
  const dirty = isDirty(ws.draft, ws.saved), locked = ws.busy || runs.busy;
  const guard = runDisabledReason(ws.draft, ws.saved);
  const selectNode = (id: string | null) => { setSelected(id); if (id) { setInspector(true); setSidebar(false); if (mobile) setDrawer(false); } };
  const showDrawer = (next: DrawerTab) => { setTab(next); setDrawer(true); setSidebar(false); setInspector(false); };
  const switchDraft = (action: () => void) => {
    const wrapped = () => { action(); setSelected(null); setSidebar(false); setInspector(false); setDrawer(false); };
    if (dirty) setConfirmAction({ title: '저장하지 않은 변경 사항', message: '다른 워크플로로 이동하면 현재 초안의 변경 사항을 잃습니다. 이동할까요?', action: wrapped });
    else wrapped();
  };
  const addNode = (kind: NodeKind, position?: { x: number; y: number }) => {
    if (!ws.draft || locked) return;
    const node = makeNode(kind), last = ws.draft.nodes.at(-1);
    node.position = position || { x: last ? last.position.x + 280 : 80, y: last?.position.y ?? 180 };
    ws.edit({ ...ws.draft, nodes: [...ws.draft.nodes, node] }); selectNode(node.id);
  };
  return <div className={`app-shell ${section === 'connections' ? 'connections-view' : ''}`}>
    <header className="app-header"><div className="brand"><span className="brand-mark"><Layers3 size={22} /></span><strong>Lakehouse</strong><span>Studio</span></div><div className="header-context"><span className="local-indicator" />로컬 작업 공간<span className="header-divider">/</span><span>데이터 워크플로</span></div><Button variant="ghost" className="auth-button" onClick={() => setTokenOpen(true)}>API 인증</Button></header>
    <nav className="nav-rail" aria-label="주 메뉴"><Button variant="ghost" className={section === 'editor' ? 'active' : ''} aria-label="워크플로 편집기" title="워크플로" onClick={() => setSection('editor')}><WorkflowIcon size={21} /></Button><Button variant="ghost" className={section === 'connections' ? 'active' : ''} aria-label="연결 관리" title="연결 관리" onClick={() => setSection('connections')}><Database size={21} /></Button><Button variant="ghost" aria-label="실행 이력 열기" title="실행 이력" onClick={() => { setSection('editor'); showDrawer('runs'); }}><History size={21} /></Button><span className="rail-version">0.1</span></nav>
    <div className={`sidebar-slot ${sidebar ? 'is-open' : ''}`}><Sidebar workflows={ws.workflows} draft={ws.draft} nodeTypes={ws.nodeTypes} busy={locked || ws.loading} onCreate={() => switchDraft(ws.create)} onSelect={id => switchDraft(() => void ws.select(id))} onAdd={addNode} onClose={() => setSidebar(false)} /></div>
    <main className="main-workspace">
      {section === 'connections' ? <ConnectionsManager connections={ws.connections} onSave={ws.saveConnection} onDelete={ws.deleteConnection} onBack={() => setSection('editor')} /> : <>
        <div className="workflow-toolbar"><div className="workflow-heading"><Button className="sidebar-toggle" variant="ghost" onClick={() => { setSidebar(!sidebar); setInspector(false); }} aria-label="워크플로 및 노드 목록 열기"><Menu size={19} /></Button>{ws.draft ? <div className="workflow-title"><input aria-label="워크플로 이름" value={ws.draft.name} disabled={locked} onChange={e => ws.edit({ ...ws.draft!, name: e.target.value })} /><span className={`save-state ${dirty ? 'dirty' : ''}`}>{dirty ? '저장하지 않은 초안' : `저장됨 · r${ws.saved?.revision}`}</span></div> : <h1>워크플로 편집기</h1>}</div>
          <div className="toolbar-actions"><Button disabled={!ws.draft || locked} onClick={() => { showDrawer('validation'); void ws.validate(); }}><CheckCheck size={16} />검증</Button><Button className="plan-action" disabled={!ws.draft || locked} onClick={() => { showDrawer('plan'); void ws.compile(); }}><Code2 size={16} />계획 보기</Button><Button disabled={!dirty || locked} onClick={() => void ws.save()}><Save size={16} />저장</Button><Button variant="primary" disabled={!!guard || locked || isActiveRun(runs.active)} title={guard || (isActiveRun(runs.active) ? '진행 중인 실행을 확인하세요.' : '저장된 리비전 실행')} onClick={() => { showDrawer('runs'); void runs.prepare(); }}><Play size={16} />{runs.busy ? '요청 중…' : '실행'}</Button></div>
        </div>
        <div className="status-strip"><div>{ws.draft ? <><span className="draft-dot" /><span>{guard || `r${ws.saved?.revision} 저장본 · 엔진 상태 미확인`}</span></> : <span>노드를 연결해 데이터 흐름을 구성하세요.</span>}</div><div className="button-group"><Button variant="ghost" className="mobile-only" onClick={() => setSection('connections')}><Database size={16} />연결</Button><Button variant="ghost" disabled={!ws.draft || mobile} aria-label="단계 목록 전환" aria-pressed={listMode || mobile} onClick={() => setListMode(!listMode)} title={mobile ? '모바일은 단계 목록을 사용합니다.' : '캔버스 / 단계 목록 전환'}><List size={16} /><span className="optional-label">단계 목록</span></Button><Button variant="ghost" disabled={!ws.draft} onClick={() => { setSelected(null); setInspector(true); setSidebar(false); }} aria-label="워크플로 설정 열기"><SlidersHorizontal size={16} /><span className="optional-label">설정</span></Button><Button variant="ghost" disabled={!ws.draft || locked} aria-label="워크플로 삭제" onClick={() => setConfirmAction({ title: '워크플로를 삭제할까요?', message: `${ws.draft?.name} 워크플로를 삭제합니다. 원격 데이터는 삭제하지 않습니다.`, action: () => void ws.remove() })}><Trash2 size={16} /></Button></div></div>
        {ws.error && <div className="workspace-notice"><ErrorNotice message={ws.error}>{ws.conflict ? <Button onClick={() => switchDraft(() => { if (ws.saved) void ws.select(ws.saved.id); })}>서버 리비전 다시 불러오기</Button> : <Button disabled={ws.loading} onClick={() => void ws.reload()}><RefreshCw size={15} />다시 시도</Button>}</ErrorNotice></div>}
        {ws.notice && <p className="save-notice" role="status">{ws.notice}</p>}
        <div className="editor-body">
          {ws.loading && !ws.draft ? <div className="empty-state" role="status"><div className="loading-ring" /><h2>작업 공간을 불러오는 중</h2><p>저장된 워크플로와 연결 정의를 확인합니다.</p></div> : ws.draft ? <Suspense fallback={<div className="empty-state" role="status">편집기를 불러오는 중…</div>}><Canvas key={ws.draft.id} workflow={ws.draft} selected={selected} disabled={locked} onChange={ws.edit} onSelect={selectNode} onAdd={addNode} listMode={listMode || mobile} /></Suspense> : <div className="empty-state"><Boxes size={38} /><span className="overline">BUILD YOUR DATA FLOW</span><h1>데이터의 다음 단계를 연결하세요</h1><p>RDB에서 Spark로, Iceberg에서 Trino까지.<br />노드를 연결하고 검증한 뒤 실제 엔진에서 실행합니다.</p><Button variant="primary" onClick={ws.create} disabled={ws.loading}><Plus size={17} />첫 워크플로 만들기</Button>{ws.error && <p className="hint">현재 API를 사용할 수 없습니다. 초안을 편집해도 서버 연결 전에는 저장하거나 실행할 수 없습니다.</p>}</div>}
          {ws.draft && <div className={`inspector-slot ${inspector ? 'is-open' : ''}`}><Inspector key={`${ws.draft.id}-${selected}`} workflow={ws.draft} selected={selected} connections={ws.connections} disabled={locked} onChange={ws.edit} onClose={() => { setInspector(false); setSelected(null); }} /></div>}
        </div>
        <ExecutionDrawer open={drawer} tab={tab} onOpen={setDrawer} onTab={setTab} runs={runs} validation={ws.validation} plan={ws.plan} onNode={selectNode} saved={!!ws.saved} />
      </>}
    </main>
    {confirmAction && <Modal title={confirmAction.title} onClose={() => setConfirmAction(null)}><div className="modal-content"><p>{confirmAction.message}</p><div className="dialog-actions"><Button onClick={() => setConfirmAction(null)}>돌아가기</Button><Button variant="danger" onClick={() => { confirmAction.action(); setConfirmAction(null); }}>계속</Button></div></div></Modal>}
    {runs.writePlan && <Modal title="실제 데이터 쓰기 확인" busy={runs.busy} onClose={runs.dismiss}><div className="modal-content"><p className="callout warning">저장된 리비전 r{runs.writePlan.revision}을 실행합니다. 아래 대상과 모드를 확인하세요. 추가·생성·병합은 실제 데이터를 변경하며, 취소 요청이 이미 완료된 쓰기를 되돌리지는 않습니다.</p><PlanDetail plan={runs.writePlan} saved />{runs.error && <ErrorNotice message={runs.error} />}<div className="dialog-actions"><Button disabled={runs.busy} onClick={runs.dismiss}>실행하지 않음</Button><Button variant="primary" disabled={runs.busy} onClick={() => void runs.confirm()}>쓰기 확인 후 실행</Button></div></div></Modal>}
    {tokenOpen && <Modal title="API 세션 인증" onClose={() => setTokenOpen(false)}><form className="modal-content" onSubmit={e => { e.preventDefault(); setSessionToken(token); setToken(''); setTokenOpen(false); void ws.reload(); }}><p>인증이 필요한 서버에서만 사용합니다. 토큰은 메모리에만 유지되며 새로고침하면 지워집니다.</p><Field label="API Bearer 토큰" type="password" autoComplete="off" value={token} onChange={e => setToken(e.target.value)} /><div className="dialog-actions"><Button onClick={() => { setSessionToken(''); setToken(''); setTokenOpen(false); }}>인증 지우기</Button><Button variant="primary" type="submit">세션에 적용</Button></div></form></Modal>}
  </div>;
}