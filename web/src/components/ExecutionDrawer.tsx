import { CheckCheck, ChevronDown, ChevronUp, Code2, History, RefreshCw, Square } from 'lucide-react';
import type { ExecutionPlan, ValidationResult } from '../types';
import type { RunsState } from '../hooks/useRuns';
import { isActiveRun } from '../hooks/useRuns';
import { PlanDetail, RunDetail, formatTime } from './RunDetail';
import { Button, ErrorNotice, StatusBadge } from './ui';

export type DrawerTab = 'runs' | 'validation' | 'plan';
export function ExecutionDrawer({ open, tab, onOpen, onTab, runs, validation, plan, onNode, saved }: { open: boolean; tab: DrawerTab; onOpen: (open: boolean) => void; onTab: (tab: DrawerTab) => void; runs: RunsState; validation: ValidationResult | null; plan: ExecutionPlan | null; onNode: (id: string) => void; saved: boolean }) {
  return <section className={`execution-drawer ${open ? 'is-open' : ''}`} aria-label="검증 및 실행 기록">
    <div className="drawer-bar"><div className="drawer-tabs">{([{ id: 'runs', label: '실행 이력', Icon: History }, { id: 'validation', label: '검증', Icon: CheckCheck }, { id: 'plan', label: '실행 계획', Icon: Code2 }] as const).map(({ id, label, Icon }) => <Button key={id} variant="ghost" className={tab === id && open ? 'active' : ''} onClick={() => { onTab(id); onOpen(true); }} aria-pressed={tab === id && open}><Icon size={16} />{label}{id === 'runs' && runs.active && <span className="drawer-status-dot" />}</Button>)}</div><Button variant="ghost" onClick={() => onOpen(!open)} aria-label={open ? '실행 패널 접기' : '실행 패널 펼치기'}>{open ? <ChevronDown size={18} /> : <ChevronUp size={18} />}</Button></div>
    {open && <div className="drawer-content">
      {tab === 'runs' && <><div className="run-toolbar"><span>저장된 리비전의 실제 실행만 표시합니다.</span><div className="button-group"><Button variant="ghost" disabled={!saved || runs.loading} onClick={() => void runs.refresh()}><RefreshCw size={15} />새로고침</Button>{isActiveRun(runs.active) && <Button variant="danger" disabled={runs.busy || runs.active?.status === 'cancel_requested'} onClick={() => void runs.cancel()}><Square size={14} />{runs.active?.status === 'cancel_requested' ? '취소 요청됨' : '실행 취소'}</Button>}</div></div>
        {runs.error && <ErrorNotice message={runs.error} />}
        {runs.loading && <p className="empty-inline" role="status">실행 이력을 불러오는 중…</p>}
        {!runs.loading && !runs.runs.length && <div className="empty-run"><History size={25} /><h3>아직 실행 기록이 없습니다</h3><p>워크플로를 저장하고 실행하면 단계별 로그와 실제 결과가 표시됩니다.</p></div>}
        {!!runs.runs.length && <div className="run-layout"><div className="run-list" aria-label="실행 선택">{runs.runs.map(run => <button key={run.id} className={runs.active?.id === run.id ? 'active' : ''} onClick={() => runs.choose(run)}><StatusBadge status={run.status} /><span>r{run.revision} · {formatTime(run.createdAt)}</span></button>)}</div>{runs.active && <RunDetail run={runs.active} />}</div>}
      </>}
      {tab === 'validation' && (validation ? <div className="validation"><p className={`callout ${validation.valid ? '' : 'warning'}`}>{validation.valid ? '구조 검증 통과 · 연결 상태나 실행 성공을 뜻하지 않습니다.' : `${validation.errors.length}개의 오류를 수정하세요.`}</p>{[...validation.errors, ...validation.warnings].map((issue, i) => <div className="validation-issue" key={i}><code>{issue.code}</code><p>{issue.message}</p>{issue.nodeId && <Button onClick={() => onNode(issue.nodeId!)}>노드로 이동</Button>}</div>)}</div> : <p className="empty-inline">상단의 검증 버튼으로 현재 초안을 검사하세요. 편집하면 이전 검증 결과는 지워집니다.</p>)}
      {tab === 'plan' && (plan ? <PlanDetail plan={plan} /> : <p className="empty-inline">상단의 계획 보기로 현재 초안을 컴파일하세요. 아직 실행되지 않습니다.</p>)}
    </div>}
  </section>;
}