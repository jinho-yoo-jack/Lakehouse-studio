use crate::{
    sql::quote,
    strategies::{DefinitionContext, DefinitionPlan, SourceDefinition},
    validation::issue,
    Node, NodeTypeInfo, ValidationIssue, ValidationResult,
};
use serde::Deserialize;

pub struct SampleSourceDefinition;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SampleConfig {
    start: i64,
    end: i64,
    partitions: u32,
}

fn parse(node: &Node) -> Result<SampleConfig, Vec<ValidationIssue>> {
    let config = serde_json::from_value::<SampleConfig>(node.config.clone())
        .ok()
        .filter(|c| {
            c.end
                .checked_sub(c.start)
                .is_some_and(|rows| rows > 0 && rows <= 1_000_000_000)
                && (1..=1024).contains(&c.partitions)
        });
    config.ok_or_else(|| {
        vec![issue(
            Some(&node.id),
            "invalid_config",
            "Sample range needs signed bounds, 1..1000000000 rows, and 1..1024 partitions.",
        )]
    })
}

impl SourceDefinition for SampleSourceDefinition {
    fn kind(&self) -> &'static str {
        "sample_source"
    }
    fn metadata(&self) -> NodeTypeInfo {
        super::info(
            self.kind(),
            "Spark 샘플 범위",
            "Spark에서 실제 숫자 범위를 생성합니다.",
            "source",
        )
    }
    fn validate(&self, node: &Node, _context: &DefinitionContext<'_>) -> ValidationResult {
        match parse(node) {
            Ok(_) => ValidationResult {
                valid: true,
                errors: vec![],
                warnings: vec![issue(
                    Some(&node.id),
                    "sample_data",
                    "Sample source uses real Spark-generated data, not production input.",
                )],
            },
            Err(errors) => ValidationResult {
                valid: false,
                errors,
                warnings: vec![],
            },
        }
    }
    fn compile(
        &self,
        node: &Node,
        view: &str,
        _context: &DefinitionContext<'_>,
    ) -> Result<DefinitionPlan, Vec<ValidationIssue>> {
        let c = parse(node)?;
        Ok(DefinitionPlan {
            config: node.config.clone(),
            sql: vec![format!(
                "CREATE OR REPLACE TEMP VIEW {} AS SELECT * FROM range({}, {}, 1, {})",
                quote(view),
                c.start,
                c.end,
                c.partitions
            )],
        })
    }
}
