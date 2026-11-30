//! SQL rendering accepts identifiers and scalar values already checked by validation.

pub(crate) fn quote(identifier: &str) -> String {
    format!("`{identifier}`")
}

pub(crate) fn quote_path(path: &str) -> String {
    path.split('.').map(quote).collect::<Vec<_>>().join(".")
}

// Hex UTF-8 strings are independent of spark.sql.parser.escapedStringLiterals.
pub(crate) fn literal(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(s) => {
            let hex: String = s.bytes().map(|b| format!("{b:02x}")).collect();
            format!("decode(unhex('{hex}'), 'UTF-8')")
        }
        serde_json::Value::Bool(b) => if *b { "TRUE" } else { "FALSE" }.into(),
        serde_json::Value::Number(n) => n.to_string(),
        _ => "NULL".into(), // Only validated scalars reach compilation.
    }
}
