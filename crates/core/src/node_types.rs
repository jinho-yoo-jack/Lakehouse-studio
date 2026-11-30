use crate::{
    strategies::{default_registry, info},
    DefinitionRegistry, NodeTypeInfo,
};

pub(crate) const TRANSFORMS: &[(&str, &str, &str, &str)] = &[
    (
        "manual_trigger",
        "수동 시작",
        "저장된 워크플로를 직접 실행합니다.",
        "trigger",
    ),
    (
        "filter",
        "조건 필터",
        "열과 조건으로 필요한 행만 선택합니다.",
        "transform",
    ),
    (
        "select",
        "열 선택",
        "필요한 열을 선택하고 이름을 변경합니다.",
        "transform",
    ),
    (
        "aggregate",
        "그룹 집계",
        "그룹별 합계·평균·건수를 계산합니다.",
        "transform",
    ),
    (
        "join",
        "데이터 결합",
        "왼쪽과 오른쪽 입력을 키로 결합합니다.",
        "transform",
    ),
    (
        "preview",
        "결과 미리보기",
        "실제 Spark 결과를 최대 100행 조회합니다.",
        "output",
    ),
    (
        "trino_check",
        "Trino 검증",
        "저장된 테이블의 실제 행 수를 확인합니다.",
        "verification",
    ),
];

pub fn node_types() -> Vec<NodeTypeInfo> {
    node_types_with_registry(&default_registry())
}

pub fn node_types_with_registry(registry: &DefinitionRegistry) -> Vec<NodeTypeInfo> {
    let mut nodes: Vec<_> = TRANSFORMS
        .iter()
        .map(|(kind, title, description, category)| info(kind, title, description, category))
        .collect();
    nodes.extend(registry.metadata());
    nodes.sort_by(|a, b| a.kind.cmp(&b.kind));
    nodes
}
