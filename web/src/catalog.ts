import { Database, Play, FlaskConical, ListFilter, Columns3, Sigma, GitMerge, Layers3, Table2, ShieldCheck } from 'lucide-react';
import type { Config, NodeKind } from './types';

export const catalog = {
  manual_trigger: { title: '수동 시작', category: '시작', description: '저장된 워크플로를 직접 실행', icon: Play, tone: 'node-tone-neutral' },
  sample_source: { title: 'Spark 샘플 범위', category: '데이터 소스', description: 'Spark에서 실제 숫자 범위 생성', icon: FlaskConical, tone: 'node-tone-source' },
  jdbc_source: { title: 'RDB 테이블', category: '데이터 소스', description: 'PostgreSQL · MySQL 병렬 읽기', icon: Database, tone: 'node-tone-source' },
  filter: { title: '조건 필터', category: '변환', description: '열과 조건으로 필요한 행만 선택', icon: ListFilter, tone: 'node-tone-transform' },
  select: { title: '열 선택', category: '변환', description: '필요한 열 선택 및 이름 변경', icon: Columns3, tone: 'node-tone-transform' },
  aggregate: { title: '그룹 집계', category: '변환', description: '그룹별 합계 · 평균 · 건수', icon: Sigma, tone: 'node-tone-transform' },
  join: { title: '데이터 결합', category: '변환', description: '왼쪽과 오른쪽 입력을 키로 결합', icon: GitMerge, tone: 'node-tone-transform' },
  iceberg_sink: { title: 'Iceberg 저장', category: '출력', description: 'Ceph / S3에 추가 · 생성 · 병합', icon: Layers3, tone: 'node-tone-storage' },
  preview: { title: '결과 미리보기', category: '출력', description: '실제 Spark 결과 최대 100행 조회', icon: Table2, tone: 'node-tone-storage' },
  trino_check: { title: 'Trino 검증', category: '검증', description: '저장된 테이블의 실제 행 수 확인', icon: ShieldCheck, tone: 'node-tone-verify' },
} satisfies Record<NodeKind, { title: string; category: string; description: string; icon: typeof Play; tone: string }>;

export const defaults: Record<NodeKind, Config> = {
  manual_trigger: {}, sample_source: { start: 0, end: 1000, partitions: 4 },
  jdbc_source: { connectionId: '', table: '' }, filter: { column: 'id', operator: 'gte', value: 0 },
  select: { columns: [{ source: 'id', alias: 'id' }] },
  aggregate: { groupBy: [], aggregations: [{ column: '*', function: 'count', alias: 'row_count' }] },
  join: { joinType: 'inner', on: [{ left: 'id', right: 'id' }] },
  iceberg_sink: { table: 'lake.default.example', mode: 'append', keys: [] }, preview: { limit: 20 },
  trino_check: { connectionId: '', table: 'lake.default.example', minRows: 1 },
};