# Lakehouse Studio

[English](README.md) · 한국어

Rust 기반 제어 계층과 Spark 실행 계층을 연결한 노코드 파이프라인 서비스입니다. n8n의 노드/캔버스/실행 이력 사용 방식을 참고한 독자 구현입니다.

**상태:** 로컬 MVP가 실제 Spark와 동작합니다. RDB → Iceberg/Ceph → Trino 전체 통합과 운영 Kubernetes 배포는 아직 검증하지 않았습니다. 기본 Spark 컨테이너는 샘플 실행용이며 JDBC/Iceberg JAR를 포함한 운영 엔진 구성을 대신하지 않습니다.

- 시각적 노드 편집과 모바일 단계 목록, 드래그 또는 폼으로 입력 연결
- RDB/샘플 → 필터·열 선택·집계·JOIN → Iceberg 또는 미리보기 → Trino 행 수 검증
- 그래프 검증/실행 계획, 저장 revision, 쓰기 확인, 실행 이력, 협력적 취소
- Source/Sink Strategy, Repository/Executor 포트, SQLite 영속 저장
- 실제 결과만 표시. 연결 정의 저장은 접속 성공을 뜻하지 않습니다.

설계는 **[아키텍처.md](아키텍처.md)**, 검증 근거는 [docs/VERIFICATION.md](docs/VERIFICATION.md)에 있습니다.

## 로컬 실행

검증한 도구는 Rust 1.99, Node 26, Protobuf compiler, Docker입니다. macOS에서는 `brew install protobuf`, Debian 계열에서는 `protobuf-compiler libprotobuf-dev pkg-config`가 필요합니다. Rust/Node의 최소 지원 버전 전체 조합을 테스트한 것은 아닙니다.

프로젝트 루트에서:

```sh
docker compose up -d spark
cd web
npm ci --include=dev
npm run build
cd ..
cargo run --locked -p lakehouse-server
```

- 웹/API: <http://127.0.0.1:8787>
- Spark Connect: `sc://127.0.0.1:15002`
- 샘플 Spark UI: <http://127.0.0.1:14040>
- SQLite: `.state/lakehouse.db`

이미 샘플 Spark가 15002에서 실행 중이면 새 컨테이너를 중복으로 띄우지 마세요. 외부 Spark를 사용하려면 최초 시드 생성 전에 `LAKEHOUSE_SPARK_ENDPOINT`를 설정합니다. 이미 저장된 연결은 이 환경변수로 덮어쓰지 않으며 UI에서 수정합니다.

1. **Spark 샘플 · 필터와 집계**를 선택합니다.
2. **검증** 또는 **계획 보기**를 눌러 정의를 확인합니다. 이 단계에서는 원격 연산을 실행하지 않습니다.
3. **실행**을 누릅니다. 실제 Spark가 0..999를 생성하고 `id >= 500`을 적용합니다.
4. 관측된 결과는 `record_count=500`, `id_sum=374750`입니다.

새 워크플로는 **+**로 만들고, 라이브러리에서 노드를 추가한 다음 포트 드래그 또는 설정 패널의 **입력 노드**로 연결합니다. 저장되지 않은 초안은 실행하지 않습니다. 개발 중에는 서버를 먼저 실행하고 `web/`에서 `npm run dev`를 사용합니다(`/api`를 8787로 프록시).

## 전체 컨테이너 실행

`.env.example`을 `.env`로 복사하고 **본인이 관리하는 24자 이상의 API 토큰**을 설정한 뒤 실행합니다. `.env`는 Git/Docker build context에서 제외됩니다. 실제 비밀값을 저장소나 채팅에 붙여 넣지 마세요.

```sh
docker compose up --build -d
```

UI의 **API 인증**에 설정한 토큰을 입력합니다. 토큰은 브라우저 메모리에만 있으며 새로고침 시 다시 입력합니다. 컨테이너 내부는 non-loopback 바인딩이므로 토큰이 없으면 기동을 거부합니다. 호스트 공개 포트는 loopback으로 제한했습니다. 네이티브 서버가 8787을 사용 중이면 두 방식을 동시에 시작하지 마세요.

`studio-state` 볼륨에 정의/이력을 보존합니다. `docker compose down`은 서비스를 중지하지만 볼륨을 삭제하지 않습니다. `down -v`는 데이터 삭제이므로 일상적인 종료 명령으로 사용하지 마세요.

## 실제 RDB / Ceph RGW / Iceberg / Trino 연결

**주문 데이터 → Iceberg**는 설정 예시입니다. 다음 조건을 준비하기 전에는 전체 흐름이 성공한다고 간주하지 마세요.

1. Spark 서버에 사용 중인 Spark/Scala 버전과 호환되는 Iceberg runtime, Iceberg S3FileIO 의존성, PostgreSQL 또는 MySQL JDBC driver를 설치합니다. `IcebergSparkSessionExtensions` 등 정적 설정은 **Spark 서버 시작 시** 적용합니다.
2. Lakekeeper 등 Iceberg REST catalog에 warehouse와 namespace를 준비합니다. 이 앱은 namespace를 자동 생성하거나 Ceph를 설치하지 않습니다.
3. 연결 관리에서 Spark, RDB, REST catalog, Ceph RGW S3, Trino 주소를 실제 환경으로 변경합니다. RDB JDBC URL에는 자격증명/쿼리 파라미터를 넣지 않습니다.
4. S3 연결의 region/path-style, catalog 연결의 `catalogName`, `warehouse`, `storageConnectionId`를 맞춥니다. 예제의 `lake`는 **Spark catalog 이름**입니다. Trino 쪽 이름이 다르면 해당 테이블 접근 구성을 별도로 맞춰야 합니다.
5. 비밀값 대신 `LH_SECRET_PG_PASSWORD`, `LH_SECRET_S3_ACCESS_KEY`, `LH_SECRET_S3_SECRET_KEY` 같은 **환경변수 이름**을 연결에 저장합니다. 실제 값은 실행 API 서버의 환경에 주입합니다. native `cargo run`은 `.env`를 자동으로 읽지 않습니다. Docker Compose는 명시된 변수를 컨테이너로 전달합니다.
6. Iceberg `create`/`append`/`merge` 및 Trino 검증을 작은 테스트 테이블에서 먼저 확인합니다. 쓰기에는 명시적인 사용자 확인이 필요합니다.

Iceberg/Trino 설정과 지원 범위: [crates/runner/README.md](crates/runner/README.md), [docs/CONTRACT.md](docs/CONTRACT.md). Source/Sink 및 후속 검증의 확장 계약은 [docs/STRATEGIES.md](docs/STRATEGIES.md)가 우선합니다.

## 설정

| 환경변수 | 기본값 / 의미 |
|---|---|
| `LAKEHOUSE_BIND` | `127.0.0.1:8787`; 외부 바인딩에는 API 토큰 필수 |
| `LAKEHOUSE_API_TOKEN` | API bearer token; non-loopback에서 최소 24자 |
| `LAKEHOUSE_DATA_DIR` | `.state`; SQLite 디렉터리 |
| `LAKEHOUSE_WEB_DIR` | `web/dist`; 빌드된 UI |
| `LAKEHOUSE_SEED` | `true`; 최초 한 번 예제 생성, 사용자 수정/삭제는 보존 |
| `LAKEHOUSE_SPARK_ENDPOINT` | `sc://127.0.0.1:15002`; 최초 시드에만 사용 |
| `LAKEHOUSE_MAX_PARALLEL` | `2`; 1..16, 초과 요청은 거부하고 무한 대기열을 만들지 않음 |
| `LH_SECRET_*` | 연결에서 명시적으로 참조한 값만 해석 |

## Kubernetes

`deploy/kubernetes.yaml`에 Namespace, PVC, 단일 replica Deployment, ClusterIP Service가 있습니다. **스키마 검증만 수행했으며 클러스터에 적용하지 않았습니다.**

배포 전에는 이미지를 사설 레지스트리에 준비하고 manifest의 image를 변경하세요. 대상 namespace에 `lakehouse-studio-secrets` Secret을 준비해 `LAKEHOUSE_API_TOKEN`과 필요한 `LH_SECRET_*` 환경변수를 넣어야 합니다. 기본 StorageClass 또는 별도 PVC 구성을 확인하세요. Kubernetes 예제는 시드를 끕니다.

SQLite 때문에 replica는 1이고 업데이트 전략은 `Recreate`입니다. Spark/Ceph/Lakekeeper/Trino는 별도 서비스입니다. TLS reverse proxy, NetworkPolicy, 인증/인가, 백업·복구, 자원 제한과 실제 부하 검증을 갖추기 전에는 운영용으로 간주하지 마세요. Spark Connect 어댑터는 현재 `sc://host:port`만 지원하므로 별도의 보호된 네트워크 경계가 필요합니다.

## 검증 명령

```sh
cargo fmt --all --check
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test -p lakehouse-runner --test spark_smoke real_spark_range_filter_aggregate_preview -- --ignored --nocapture
python3 scripts/smoke-api.py --output docs/evidence/api-smoke.json
cd web && npm test && npm run build
```

실제 Spark smoke는 별도로 실행 중인 loopback Spark를 사용합니다. API smoke는 토큰 없는 **로컬 테스트 서버**, 기본 예제와 Spark가 필요하며, 테스트용 연결/워크플로를 자체 생성 후 제거합니다. RDB/S3에는 쓰지 않습니다.

## 운영 의미와 제한

- Rust는 제어/계획, Spark는 분산 ETL입니다. 로컬 샘플의 `local[2]`를 Kubernetes 다중 워커 검증으로 주장하지 않습니다.
- 등록된 Source/Sink는 신뢰하는 Rust 구현체입니다. 임의 코드 업로드, SQL/셸 노드, CDC, 스케줄러, 다중 테넌트/RBAC, HA는 없습니다.
- 실행 요청 중복 방지는 end-to-end exactly-once가 아닙니다. 쓰기 timeout/연결 끊김은 커밋 결과 불명일 수 있으므로 자동 재시도하지 않습니다.
- 취소는 단계 사이에서 협력적으로 확인합니다. 진행 중인 원격 Spark 연산을 즉시 중단하거나 완료된 쓰기를 롤백하지 않습니다.
- 재시작 시 미완료 실행은 `interrupted`가 되며 자동 재실행하지 않습니다.
- 구조/단위 테스트 통과는 실제 RDB/Ceph/Lakekeeper/Trino 호환성, 운영 보안, 부하/복구 검증을 대신하지 않습니다.

## 기여 및 라이선스

버그 제보와 개선 제안은 [GitHub Issues](https://github.com/jinho-yoo-jack/Lakehouse-studio/issues), 기여 절차는 [CONTRIBUTING.md](CONTRIBUTING.md), 보안 관련 주의사항은 [SECURITY.md](SECURITY.md)를 참고하세요.

이 저장소의 코드는 [Apache License 2.0](LICENSE)에 따라 배포됩니다. n8n의 코드나 자산을 포함하지 않으며, 외부 엔진·라이브러리의 라이선스는 각 프로젝트를 따릅니다.
