use super::{invalid, plan, CompileError};
use crate::formula_indicator::{parameter, validate, MAX_EXPRESSION_BYTES};
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::Read;
use std::path::Path;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    expression: String,
    #[serde(default)]
    params: serde_json::Map<String, Value>,
}

pub(super) fn normalize(config: &mut Value, root: &Path) -> Result<(), CompileError> {
    let defaults = config["params"].clone();
    let domains = config["parameter_domains"].clone();
    let Some(fields) = config["computed_fields"].as_array_mut() else {
        return Ok(());
    };
    for field in fields {
        if field["type"] != "formula"
            && field["op"] != "indicator.formula"
            && field["op"] != "formula"
        {
            continue;
        }
        let name = field["name"].as_str().unwrap_or_default().to_owned();
        normalize_field(field, root, &defaults, &domains)
            .map_err(|error| invalid(format!("formula {name}: {error}")))?;
    }
    Ok(())
}

fn normalize_field(
    field: &mut Value,
    root: &Path,
    defaults: &Value,
    domains: &Value,
) -> Result<(), String> {
    let object = field.as_object_mut().ok_or("formula must be an object")?;
    if object.keys().any(|key| {
        !matches!(
            key.as_str(),
            "name" | "type" | "op" | "expression" | "definition" | "params"
        )
    }) || object
        .get("op")
        .is_some_and(|op| op != "formula" && op != "indicator.formula")
        || object.get("type").is_some_and(|kind| kind != "formula")
    {
        return Err("unexpected or conflicting formula fields".into());
    }
    let spec = match (object.get("expression"), object.get("definition")) {
        (Some(expression), None) => Definition {
            expression: expression
                .as_str()
                .ok_or("expression must be a string")?
                .into(),
            params: Default::default(),
        },
        (None, Some(definition)) => read_definition(
            root,
            definition.as_str().ok_or("definition must be a name")?,
        )?,
        _ => return Err("supply one expression or definition".into()),
    };
    let mut params = spec.params;
    if let Some(defaults) = defaults.as_object() {
        params.extend(defaults.clone());
    }
    if let Some(overrides) = object.get("params") {
        params.extend(
            overrides
                .as_object()
                .ok_or("params must be an object")?
                .clone(),
        );
    }
    let mut bound = serde_json::Map::new();
    validate(&spec.expression, |name| {
        if let Some(domain) = domains.get(name) {
            let (_, values) = plan::axis(domain).map_err(|error| error.to_string())?;
            if values.is_empty() {
                return Err(format!("formula parameter domain is empty: {name}"));
            }
            return values.iter().map(|value| parameter(value, name)).collect();
        }
        parameter(&params.get(name).cloned().unwrap_or(Value::Null), name).map(|v| vec![v])
    })?;
    // Materialize fallback values into the frozen config. Candidate bindings override them.
    for (key, value) in params {
        if value.is_number() {
            bound.insert(key, value);
        }
    }
    object.remove("type");
    object.remove("definition");
    object.insert("op".into(), json!("indicator.formula"));
    object.insert("expression".into(), json!(spec.expression));
    object.insert("params".into(), json!(bound));
    Ok(())
}

fn read_definition(root: &Path, name: &str) -> Result<Definition, String> {
    let name = name.strip_suffix(".json").unwrap_or(name);
    if name.is_empty()
        || name.len() > 96
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err("definition must be a name under workspace/indicators/custom".into());
    }
    let root = root.canonicalize().map_err(|err| err.to_string())?;
    let dir = root
        .join("workspace/indicators/custom")
        .canonicalize()
        .map_err(|err| err.to_string())?;
    let file = dir
        .join(format!("{name}.json"))
        .canonicalize()
        .map_err(|err| format!("definition {name}: {err}"))?;
    if !dir.starts_with(&root) || file.parent() != Some(dir.as_path()) {
        return Err("formula definition resolves outside its workspace directory".into());
    }
    let limit = (MAX_EXPRESSION_BYTES * 4) as u64;
    let mut data = Vec::new();
    std::fs::File::open(file)
        .and_then(|file| file.take(limit + 1).read_to_end(&mut data))
        .map_err(|err| err.to_string())?;
    if data.len() as u64 > limit {
        return Err("formula definition exceeds its byte limit".into());
    }
    serde_json::from_slice(&data).map_err(|err| err.to_string())
}
