import { useState } from 'react';
import { Plus, Trash2 } from 'lucide-react';
import type { Config, ConnectionDefinition, WorkflowNode } from '../types';
import { Button, ConnectionSelect, Field, SelectField } from './ui';

export interface NodeFieldsProps { node: WorkflowNode; connections: ConnectionDefinition[]; onChange: (node: WorkflowNode) => void }
type Row = Record<string, string>;

export function StringList({ label, values, onChange }: { label: string; values: string[]; onChange: (values: string[]) => void }) {
  return <fieldset className="array-field"><legend>{label}</legend>{values.map((value, index) => <div className="inline-field" key={index}>
    <Field label={`${label} ${index + 1}`} value={value} onChange={e => onChange(values.map((v, i) => i === index ? e.target.value : v))} />
    <Button variant="ghost" aria-label={`${label} ${index + 1} 삭제`} onClick={() => onChange(values.filter((_, i) => i !== index))}><Trash2 size={16} /></Button>
  </div>)}<Button onClick={() => onChange([...values, ''])}><Plus size={16} />{label} 추가</Button></fieldset>;
}

export function NodeFields({ node, connections, onChange }: NodeFieldsProps) {
  const c = node.config;
  const [valueType, setValueType] = useState(c.value === null ? 'null' : typeof c.value === 'undefined' ? 'string' : typeof c.value);
  const set = (key: string, value: unknown) => onChange({ ...node, config: { ...c, [key]: value } });
  const text = (key: string, label: string, hint?: string) => <Field label={label} value={String(c[key] ?? '')} hint={hint} onChange={e => set(key, e.target.value)} />;
  const number = (key: string, label: string, min?: number, max?: number) => <Field label={label} type="number" step="1" min={min} max={max} value={c[key] as number ?? ''} onChange={e => set(key, e.target.value === '' ? '' : Number(e.target.value))} />;
  const select = (key: string, label: string, options: [string, string][]) => <SelectField label={label} value={String(c[key] ?? '')} onChange={v => set(key, v)}>{options.map(([value, title]) => <option key={value} value={value}>{title}</option>)}</SelectField>;
  const connection = (kinds: string[], label: string) => <ConnectionSelect label={label} value={String(c.connectionId ?? '')} kinds={kinds} connections={connections} onChange={v => set('connectionId', v)} />;
  const rows = (key: string, fields: [string, string][], addLabel: string, blank: Row) => {
    const items = (c[key] || []) as Row[];
    return <div className="structured-rows">{items.map((row, index) => <fieldset key={index} className="array-field"><legend>{index + 1}</legend>
      {fields.map(([field, label]) => field === 'function'
        ? <SelectField key={field} label={`${label} ${index + 1}`} value={row[field]} onChange={v => set(key, items.map((item, i) => i === index ? { ...item, [field]: v } : item))}>{['sum', 'count', 'min', 'max', 'avg'].map(fn => <option key={fn}>{fn}</option>)}</SelectField>
        : <Field key={field} label={`${label} ${index + 1}`} value={row[field] || ''} onChange={e => set(key, items.map((item, i) => i === index ? { ...item, [field]: e.target.value } : item))} />)}
      <Button variant="ghost" onClick={() => set(key, items.filter((_, i) => i !== index))} aria-label={`${addLabel} 항목 ${index + 1} 삭제`}><Trash2 size={16} />항목 삭제</Button>
    </fieldset>)}<Button onClick={() => set(key, [...items, { ...blank }])}><Plus size={16} />{addLabel}</Button></div>;
  };
  const strings = (key: string, label: string) => <StringList label={label} values={(c[key] || []) as string[]} onChange={v => set(key, v)} />;
  let fields;
  switch (node.kind) {
    case 'manual_trigger': fields = <p className="callout">실행 버튼을 누르면 저장된 리비전으로 시작합니다. 자동 예약이나 백그라운드 실행은 하지 않습니다.</p>; break;
    case 'sample_source': fields = <><p className="callout">샘플 데이터 · 실제 Spark range로 <code>id</code> 열을 생성합니다. Spark 연결이 필요합니다.</p>{number('start', '시작 값 (포함)')}{number('end', '끝 값 (미포함)')}{number('partitions', '파티션 수', 1)}</>; break;
    case 'jdbc_source': fields = <>
      {connection(['postgres', 'mysql'], 'RDB 연결')}{text('table', '원본 테이블', '예: public.orders · SQL이 아닌 테이블 식별자')}
      <label className="checkbox"><input type="checkbox" checked={c.partitionColumn !== undefined} onChange={e => {
        const next: Config = { ...c };
        if (e.target.checked) Object.assign(next, { partitionColumn: 'id', lowerBound: 0, upperBound: 1000, numPartitions: 4 });
        else for (const key of ['partitionColumn', 'lowerBound', 'upperBound', 'numPartitions']) delete next[key];
        onChange({ ...node, config: next });
      }} />병렬 읽기 사용</label>
      {c.partitionColumn !== undefined && <div className="field-group">{text('partitionColumn', '분할 열')}{number('lowerBound', '분할 하한')}{number('upperBound', '분할 상한')}{number('numPartitions', '병렬 파티션 수', 1)}<p className="hint">경계는 분할 간격을 결정하며 행 필터가 아닙니다.</p></div>}
    </>; break;
    case 'filter': fields = <>
      {text('column', '조건 열')}{select('operator', '비교 연산', [['eq', '같음 (=)'], ['ne', '같지 않음 (≠)'], ['gt', '초과 (>)'], ['gte', '이상 (≥)'], ['lt', '미만 (<)'], ['lte', '이하 (≤)'], ['contains', '문자열 포함'], ['is_null', 'NULL임'], ['is_not_null', 'NULL이 아님']])}
      {!['is_null', 'is_not_null'].includes(String(c.operator)) && <>
        <SelectField label="값 유형" value={valueType} onChange={type => { setValueType(type); set('value', type === 'null' ? null : type === 'number' ? 0 : type === 'boolean' ? true : ''); }}><option value="string">문자열</option><option value="number">숫자</option><option value="boolean">참 / 거짓</option><option value="null">NULL</option></SelectField>
        {valueType === 'boolean' ? <SelectField label="비교 값" value={String(c.value)} onChange={v => set('value', v === 'true')}><option value="true">참</option><option value="false">거짓</option></SelectField> : valueType !== 'null' && <Field label="비교 값" type={valueType === 'number' ? 'number' : 'text'} step="any" value={String(c.value ?? '')} onChange={e => set('value', valueType === 'number' && e.target.value !== '' ? Number(e.target.value) : e.target.value)} />}
      </>}
    </>; break;
    case 'select': fields = rows('columns', [['source', '원본 열'], ['alias', '출력 이름']], '열 추가', { source: '', alias: '' }); break;
    case 'aggregate': fields = <>{strings('groupBy', '그룹 열')}<p className="hint">그룹 열이 없으면 전체 데이터를 집계합니다. count의 열에 *를 사용할 수 있습니다.</p>{rows('aggregations', [['column', '집계 열'], ['function', '집계 함수'], ['alias', '결과 이름']], '집계 추가', { column: '*', function: 'count', alias: 'count' })}</>; break;
    case 'join': fields = <><p className="callout">왼쪽(left)과 오른쪽(right) 입력 포트에 각각 한 노드를 연결하세요.</p>{select('joinType', '결합 방식', [['inner', '내부 결합 (INNER)'], ['left', '왼쪽 결합 (LEFT)']])}{rows('on', [['left', '왼쪽 열'], ['right', '오른쪽 열']], '결합 키 추가', { left: '', right: '' })}</>; break;
    case 'iceberg_sink': fields = <><p className="callout warning">실제 테이블에 기록합니다. 실행 전에 대상과 모드를 확인해야 합니다.</p>{text('table', '대상 Iceberg 테이블', 'catalog.namespace.table · 워크플로 카탈로그와 일치해야 합니다.')}{select('mode', '쓰기 모드', [['append', '추가 (APPEND)'], ['create', '새 테이블 생성 (CREATE)'], ['merge', '키 기준 병합 (MERGE)']])}{c.mode === 'merge' && strings('keys', '병합 키')}</>; break;
    case 'preview': fields = <>{number('limit', '최대 결과 행', 1, 100)}<p className="hint">실제 Spark 결과를 조회합니다. 미리보기에도 실행 비용이 발생합니다.</p></>; break;
    case 'trino_check': fields = <>{connection(['trino'], 'Trino 연결')}{text('table', '검증 테이블')}{number('minRows', '최소 행 수', 0)}<p className="hint">Iceberg 저장 노드 바로 뒤에 연결하세요. COUNT(*)로 행 수만 검증합니다.</p></>; break;
    default: fields = <p className="callout warning">지원하지 않는 노드 종류입니다. 서버와 UI 버전을 확인하세요.</p>;
  }
  return <div className="node-fields"><Field label="노드 이름" value={node.label} onChange={e => onChange({ ...node, label: e.target.value })} />{fields}</div>;
}