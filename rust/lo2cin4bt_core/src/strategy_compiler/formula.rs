use super::{invalid, plan, CompileError};
use crate::formula_indicator::{parameter, validate, MAX_EXPRESSION_BYTES};
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::Read;
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    expression: String,
    #[serde(default)]
    params: serde_json::Map<String, Value>,
}

pub(crate) fn normalize(config: &mut Value, root: &Path) -> Result<BTreeMap<String, String>, CompileError> {
    let mut sources = BTreeMap::new();
    let defaults = config["params"].clone();
    let domains = config["parameter_domains"].clone();
    let Some(fields) = config["computed_fields"].as_array_mut() else {
        return Ok(sources);
    };
    for field in fields {
        if field["type"] != "formula"
            && field["op"] != "indicator.formula"
            && field["op"] != "formula"
        {
            continue;
        }
        let name = field["name"].as_str().unwrap_or_default().to_owned();
        normalize_field(field, root, &defaults, &domains, &mut sources)
            .map_err(|error| invalid(format!("formula {name}: {error}")))?;
    }
    Ok(sources)
}

fn normalize_field(
    field: &mut Value,
    root: &Path,
    defaults: &Value,
    domains: &Value,
    sources: &mut BTreeMap<String, String>,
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
        (None, Some(definition)) => {
            let name = definition.as_str().ok_or("definition must be a name")?;
            let name = name.strip_suffix(".json").unwrap_or(name);
            let bytes = definition_bytes(root, name)?;
            let digest = crate::strategy_sources::digest(&bytes);
            if sources.insert(name.into(), digest.clone()).is_some_and(|prior| prior != digest) {
                return Err("formula changed during compilation".into());
            }
            serde_json::from_slice(&bytes).map_err(|err| err.to_string())?
        },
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

pub(crate) fn definition_bytes(root: &Path, name: &str) -> Result<Vec<u8>, String> {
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
    if dir != root.join("workspace/indicators/custom") || file != dir.join(format!("{name}.json")) {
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
    Ok(data)
}
