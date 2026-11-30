import type { ExecutionPlan, RunRecord } from '../types';
import { AlertTriangle, Check, Circle, X } from 'lucide-react';
import { ErrorNotice, StatusBadge } from './ui';

export function formatTime(value?: string | null) {
  if (!value) return '—';
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? value : new Intl.DateTimeFormat('ko-KR', { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false }).format(date);
}
const cell = (value: unknown) => value === null ? 'NULL' : typeof value === 'object' ? JSON.stringify(value) : String(value);
export function RunDetail({ run }: { run: RunRecord }) {
  const preview = run.result?.preview;
  return <div className="run-detail">
    <div className="run-meta"><StatusBadge status={run.status} /><span>저장 리비전 <code>r{run.revision}</code></span><time>{formatTime(run.createdAt)}</time><code className="run-id" title={run.id}>{run.id}</code></div>
    {run.status === 'cancel_requested' && <p className="callout warning">취소를 요청했습니다. 단계 사이에서 협력적으로 중단하므로 현재 원격 쿼리는 계속 실행될 수 있습니다. 서버가 확인할 때까지 완료로 표시하지 않습니다.</p>}
    {run.status === 'interrupted' && <p className="callout warning">서버 재시작 등으로 중단되었습니다. 쓰기는 자동으로 재실행되지 않습니다.</p>}
    {run.error && <ErrorNotice message={run.error} />}
    <ol className="timeline" aria-label="실행 타임라인">{run.events.map((event, index) => <li key={`${event.at}-${index}`} className={`event-${event.status}`}>
      <span className="event-mark">{event.status === 'succeeded' ? <Check size={14} /> : event.status === 'failed' ? <X size={14} /> : <Circle size={12} />}</span>
      <time>{formatTime(event.at)}</time><div><strong>{event.message}</strong><p className="hint"><code>{event.nodeId}</code><span className="event-state"> · {({ running: '진행 중', succeeded: '완료', failed: '실패', skipped: '건너뜀' } as Record<string, string>)[event.status] || event.status}{event.rows !== undefined && ` · ${event.rows.toLocaleString('ko-KR')}행`}</span></p>{event.output !== undefined && <details><summary>단계 출력</summary><pre>{JSON.stringify(event.output, null, 2)}</pre></details>}</div>
    </li>)}</ol>
    {!run.events.length && <p className="empty-inline">아직 기록된 실행 이벤트가 없습니다.</p>}
    {preview && <section className="result-section"><div className="section-heading"><h3>실제 결과 미리보기</h3><span>{preview.rows.length}행 · 수집된 결과</span></div><div className="table-scroll"><table><thead><tr>{preview.columns.map((column, index) => <th key={`${column}-${index}`}>{column}</th>)}</tr></thead><tbody>{preview.rows.map((row, rowIndex) => <tr key={rowIndex}>{row.map((value, index) => <td key={index}>{cell(value)}</td>)}</tr>)}</tbody></table></div>{preview.rows.length === 0 && <p className="empty-inline">조회 결과가 0행입니다.</p>}</section>}
    {run.result?.checks.map(check => <div className={`check-result ${check.passed ? 'passed' : 'failed'}`} key={check.nodeId}><strong>{check.passed ? '행 수 검증 통과' : '행 수 검증 실패'}</strong><span>{check.rowCount.toLocaleString('ko-KR')}행</span><code>{check.nodeId}</code></div>)}
    {!preview && run.status === 'succeeded' && <p className="hint">이 실행에서 반환된 미리보기는 없습니다.</p>}
  </div>;
}
export function PlanDetail({ plan, saved = false }: { plan: ExecutionPlan; saved?: boolean }) {
  return <div className="plan-detail"><p className="callout">컴파일된 실행 계획입니다. 실행된 결과가 아닙니다. {saved ? `저장 리비전 r${plan.revision} 기준입니다.` : '현재 초안 기준이며 저장 후 실행합니다.'}</p>
    <div className="run-meta"><span>{plan.steps.length}단계</span><span>{plan.requiresWrite ? '실제 데이터 쓰기 포함' : '읽기 / 검증 계획'}</span><span>Spark <code>{plan.sparkConnectionId}</code></span></div>
    {plan.warnings.map((warning, i) => <p className="callout warning" key={i}><AlertTriangle size={16} />{warning}</p>)}
    <ol className="plan-steps">{plan.steps.map((step, index) => <li key={step.nodeId}><details open={saved}><summary><span className="step-number">{index + 1}</span><strong>{step.label}</strong><code>{String(step.operation.strategy || step.operation.strategyId || step.operation.kind)}</code></summary><pre>{JSON.stringify(step.operation, null, 2)}</pre></details></li>)}</ol>
    <h3>생성된 SQL · 읽기 전용</h3>{plan.sql.length ? plan.sql.map((sql, i) => <pre key={i}><code>{sql}</code></pre>) : <p className="hint">이 계획에 생성된 SQL이 없습니다.</p>}
  </div>;
}