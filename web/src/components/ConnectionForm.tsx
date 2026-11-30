import { useState, type FormEvent } from 'react';
import { Plus, Trash2 } from 'lucide-react';
import type { ConnectionDefinition, ConnectionKind } from '../types';
import { Button, ConnectionSelect, ErrorNotice, Field, SelectField, messageOf } from './ui';
export interface ConnectionFormProps { initial: ConnectionDefinition; connections: ConnectionDefinition[]; onSave: (value: ConnectionDefinition) => Promise<void>; onCancel: () => void }
export const connectionKinds: Record<ConnectionKind, string> = { spark: 'Spark Connect', postgres: 'PostgreSQL', mysql: 'MySQL', iceberg_rest: 'Iceberg REST Catalog', s3: 'Ceph / S3', trino: 'Trino' };
const endpoints: Record<ConnectionKind, string> = { spark: 'sc://localhost:15002', postgres: 'jdbc:postgresql://localhost:5432/database', mysql: 'jdbc:mysql://localhost:3306/database', iceberg_rest: 'http://localhost:8181/catalog', s3: 'http://localhost:9000', trino: 'http://localhost:8080' };

export function ConnectionForm({ initial, connections, onSave, onCancel }: ConnectionFormProps) {
  const [value, setValue] = useState(initial);
  const [sparkSettings, setSparkSettings] = useState(Object.entries(initial.kind === 'spark' ? initial.config : {}));
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);
  const setConfig = (key: string, next: string) => setValue({ ...value, config: { ...value.config, [key]: next } });
  const field = (key: string, label: string, placeholder?: string) => <Field label={label} value={value.config[key] || ''} placeholder={placeholder} onChange={e => setConfig(key, e.target.value)} />;
  const secret = (key: string, label: string, placeholder: string) => <Field label={label} value={value.secretRefs[key] || ''} placeholder={placeholder} spellCheck={false} autoComplete="off" hint="값이 아닌 API 호스트의 환경변수 이름만 입력" onChange={e => setValue({ ...value, secretRefs: { ...value.secretRefs, [key]: e.target.value } })} />;
  const submit = async (e: FormEvent) => {
    e.preventDefault(); setError('');
    const config = value.kind === 'spark' ? Object.fromEntries(sparkSettings) : value.config;
    const secretRefs = Object.fromEntries(Object.entries(value.secretRefs).filter(([, v]) => v !== ''));
    if (Object.values(secretRefs).some(ref => !/^LH_SECRET_[A-Z0-9_]+$/.test(ref))) { setError('비밀정보에는 LH_SECRET_로 시작하는 환경변수 이름만 사용할 수 있습니다. 실제 값을 입력하지 마세요.'); return; }
    if (value.kind === 'spark' && sparkSettings.some(([key, val]) => !key.startsWith('spark.') || !val)) { setError('Spark 설정 키는 spark.로 시작해야 하며 값이 필요합니다.'); return; }
    if (Object.entries(config).some(([key, val]) => /password|token|secret|access.?key|credential/i.test(key) && !/^LH_SECRET_[A-Z0-9_]+$/.test(val))) { setError('비밀 설정은 LH_SECRET_ 환경변수 REF로만 지정하세요.'); return; }
    if (/\/\/[^/]*@|[?;&](?:password|token|secret|user)=/i.test(value.endpoint)) { setError('엔드포인트에 인증정보를 넣지 마세요. 사용자와 환경변수 REF 필드를 사용하세요.'); return; }
    if (!value.name.trim() || !value.endpoint.trim()) { setError('연결 이름과 엔드포인트를 입력하세요.'); return; }
    setBusy(true);
    try { await onSave({ ...value, config: Object.fromEntries(Object.entries(config).filter(([, v]) => v !== '')), secretRefs }); }
    catch (err) { setError(messageOf(err)); }
    finally { setBusy(false); }
  };
  return <form onSubmit={submit} className="connection-form" noValidate>
    <fieldset disabled={busy} className="form-body">
      <p className="callout">연결 정의를 저장합니다. 저장은 접속 확인이 아니며, 실제 엔진 상태는 실행 시 확인됩니다.</p>
      <Field label="연결 이름" value={value.name} onChange={e => setValue({ ...value, name: e.target.value })} />
      <SelectField label="연결 종류" value={value.kind} onChange={kind => { setValue({ ...value, kind: kind as ConnectionKind, endpoint: '', config: {}, secretRefs: {} }); setSparkSettings([]); }}>{Object.entries(connectionKinds).map(([kind, title]) => <option key={kind} value={kind}>{title}</option>)}</SelectField>
      <Field label="엔드포인트" value={value.endpoint} placeholder={endpoints[value.kind]} spellCheck={false} onChange={e => setValue({ ...value, endpoint: e.target.value })} />
      {value.kind === 'spark' && <><p className="hint">Iceberg JAR와 확장 모듈은 Spark 서버에 설치해야 합니다. Connect에서 정적 확장을 추가할 수 있다고 가정하지 않습니다.</p>
        {sparkSettings.map(([key, val], index) => <fieldset className="array-field" key={index}><legend>세션 설정 {index + 1}</legend>
          <Field label={`Spark 설정 키 ${index + 1}`} value={key} placeholder="spark.sql.shuffle.partitions" onChange={e => setSparkSettings(sparkSettings.map((r, i) => i === index ? [e.target.value, val] : r))} />
          <Field label={`Spark 설정 값 ${index + 1}`} value={val} onChange={e => setSparkSettings(sparkSettings.map((r, i) => i === index ? [key, e.target.value] : r))} />
          <Button variant="ghost" onClick={() => setSparkSettings(sparkSettings.filter((_, i) => i !== index))}><Trash2 size={16} />설정 삭제</Button></fieldset>)}
        <Button onClick={() => setSparkSettings([...sparkSettings, ['', '']])}><Plus size={16} />세션 설정 추가</Button></>}
      {['postgres', 'mysql'].includes(value.kind) && <>{field('user', '데이터베이스 사용자')}{field('driver', 'JDBC 드라이버 (선택)', value.kind === 'postgres' ? 'org.postgresql.Driver' : 'com.mysql.cj.jdbc.Driver')}{secret('password', '비밀번호 환경변수 REF', 'LH_SECRET_DB_PASSWORD')}</>}
      {value.kind === 'iceberg_rest' && <>{field('catalogName', '카탈로그 이름', 'lake')}{field('warehouse', '웨어하우스', 'warehouse-name')}<ConnectionSelect label="스토리지 연결" value={value.config.storageConnectionId || ''} kinds={['s3']} connections={connections} onChange={v => setConfig('storageConnectionId', v)} />{secret('token', '카탈로그 토큰 환경변수 REF', 'LH_SECRET_CATALOG_TOKEN')}</>}
      {value.kind === 's3' && <>{field('region', '리전', 'us-east-1')}<SelectField label="경로 기반 접근" value={value.config.pathStyleAccess || ''} onChange={v => setConfig('pathStyleAccess', v)}><option value="">선택하세요</option><option value="true">사용 (Ceph 권장)</option><option value="false">사용하지 않음</option></SelectField>{secret('accessKeyId', '액세스 키 환경변수 REF', 'LH_SECRET_S3_ACCESS_KEY')}{secret('secretAccessKey', '시크릿 키 환경변수 REF', 'LH_SECRET_S3_SECRET_KEY')}</>}
      {value.kind === 'trino' && <>{field('user', 'Trino 사용자', 'lakehouse')}{field('catalog', 'Trino 카탈로그', 'lake')}{field('schema', 'Trino 스키마', 'default')}{secret('password', '비밀번호 환경변수 REF', 'LH_SECRET_TRINO_PASSWORD')}<p className="hint">비밀번호 인증은 HTTPS가 필요합니다 (명시적인 루프백 테스트 제외).</p></>}
    </fieldset>
    {error && <ErrorNotice message={error} />}
    <div className="dialog-actions"><Button disabled={busy} onClick={onCancel}>닫기</Button><Button variant="primary" type="submit" disabled={busy}>{busy ? '저장 중…' : '연결 저장'}</Button></div>
  </form>;
}