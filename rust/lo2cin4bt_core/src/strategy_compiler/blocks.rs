//! Versioned front end. Lower only native operations with an existing execution path.
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

#[cfg(test)]
#[path = "blocks/tests.rs"]
mod tests;

const OPS: &[&str] = &[
    "bar.close",
    "indicator.sma",
    "indicator.volatility",
    "crosses_above",
    "crosses_below",
];

pub fn capabilities() -> Value {
    json!({"version":1,"ops":OPS,"clock":"single_stream_close","minimum_fill_offset":1})
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Price,
    Ratio,
    Event,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::Price => "price",
            Self::Ratio => "ratio",
            Self::Event => "boolean_event",
        }
    }
}

struct Field {
    kind: Kind,
    warmup: u64,
    name: String,
}

fn message(path: &str, reason: &str) -> String {
    format!("strategy_blocks.{path}: {reason}. Use V2.5.0 strategy_blocks v1 with supported fields and prior closed bars")
}

fn allow(v: &Value, path: &str, keys: &[&str]) -> Result<(), String> {
    let obj = v
        .as_object()
        .ok_or_else(|| message(path, "expected object"))?;
    if let Some(k) = obj.keys().find(|k| !keys.contains(&k.as_str())) {
        return Err(message(&format!("{path}.{k}"), "unknown field"));
    }
    Ok(())
}

fn validate_clock(config: &Value) -> Result<(), String> {
    let data = &config["data"];
    let binding = &data["stream_binding"];
    let stream = binding["decision_stream_id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| message("clock", "missing decision stream"))?;
    if binding["execution_stream_id"] != stream {
        return Err(message("clock", "cannot align multiple streams"));
    }
    let mut matches = data["bar_time"]["streams"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|s| s["stream_id"] == stream);
    if matches
        .next()
        .is_none_or(|s| s["timestamp_semantics"]["availability_policy"] != "bar_close")
        || matches.next().is_some()
    {
        return Err(message("clock", "expected one bar_close stream"));
    }
    let actions = config["fill_model"]["actions"]
        .as_array()
        .ok_or_else(|| message("fill_model", "missing actions"))?;
    if actions.is_empty()
        || actions
            .iter()
            .any(|a| a["offset_bars"].as_u64().unwrap_or(0) == 0)
    {
        return Err(message(
            "fill_model.actions",
            "lookahead: require next bar or later",
        ));
    }
    Ok(())
}

pub fn lower(config: &mut Value) -> Result<Option<Value>, String> {
    let Some(graph) = config.get("strategy_blocks") else {
        return Ok(None);
    };
    allow(graph, "graph", &["version", "nodes", "entry", "exit"])?;
    if graph["version"] != 1 {
        return Err(message("version", "unknown graph version"));
    }
    if config.get("computed_fields").is_some() || config.get("signals").is_some() {
        return Err(message(
            "graph",
            "remove competing computed_fields and signals",
        ));
    }
    validate_clock(config)?;
    let nodes = graph["nodes"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 256)
        .ok_or_else(|| message("nodes", "expected 1..256 nodes"))?;
    let mut pending = BTreeMap::new();
    for (idx, node) in nodes.iter().enumerate() {
        let id = node["id"]
            .as_str()
            .filter(|s| {
                !s.is_empty()
                    && s.len() <= 64
                    && s.as_bytes()[0].is_ascii_alphabetic()
                    && s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
            })
            .ok_or_else(|| message(&format!("nodes[{idx}].id"), "invalid identifier"))?;
        if matches!(id, "open" | "close" | "high" | "low" | "volume")
            || pending.insert(id, node).is_some()
        {
            return Err(message(id, "reserved or duplicate id"));
        }
    }
    let mut fields = BTreeMap::<&str, Field>::new();
    let mut computed = vec![];
    let mut events = BTreeMap::new();
    let mut plan = vec![];
    let mut used = BTreeSet::new();
    while !pending.is_empty() {
        let mut resolved = None;
        for (&id, &node) in &pending {
            let op = node["op"].as_str().unwrap_or("");
            let path = format!("nodes.{id}.{op}");
            if node["version"] != 1 {
                return Err(message(&path, "unknown node version"));
            }
            if !OPS.contains(&op) {
                return Err(message(&path, "unknown op"));
            }
            let keys = match op {
                "bar.close" => &["id", "op", "version"][..],
                "indicator.sma" | "indicator.volatility" => {
                    &["id", "op", "version", "inputs", "period"][..]
                }
                _ => &["id", "op", "version", "inputs"][..],
            };
            allow(node, &path, keys)?;
            let mut inputs = vec![];
            if op != "bar.close" {
                let list = node["inputs"]
                    .as_array()
                    .ok_or_else(|| message(&path, "missing inputs"))?;
                let arity = if op.starts_with("indicator.") { 1 } else { 2 };
                if list.len() != arity {
                    return Err(message(&path, "invalid input count"));
                }
                for item in list {
                    let name = item
                        .as_str()
                        .ok_or_else(|| message(&path, "expected input id"))?;
                    if !fields.contains_key(name) && !pending.contains_key(name) {
                        return Err(message(&path, "missing input node"));
                    }
                    used.insert(name);
                    if let Some(f) = fields.get(name) {
                        inputs.push(f);
                    }
                }
                if inputs.len() != arity {
                    continue;
                }
            }
            let field = match op {
                "bar.close" => Field {
                    kind: Kind::Price,
                    warmup: 1,
                    name: "close".into(),
                },
                "indicator.sma" | "indicator.volatility" => {
                    let input = inputs[0];
                    if input.kind != Kind::Price {
                        return Err(message(&path, "input type must be price"));
                    }
                    let vol = op == "indicator.volatility";
                    let period = node["period"]
                        .as_u64()
                        .filter(|p| *p >= if vol { 2 } else { 1 } && *p <= u32::MAX as u64)
                        .ok_or_else(|| message(&path, "invalid period"))?;
                    let mut spec = json!({"name":id,"op":op,"source":input.name,"period":period});
                    if vol {
                        spec["annualize"] = json!(false);
                    }
                    computed.push(spec);
                    Field {
                        kind: if vol { Kind::Ratio } else { Kind::Price },
                        warmup: input.warmup + period - 1 + u64::from(vol),
                        name: id.to_owned(),
                    }
                }
                _ => {
                    let (a, b) = (inputs[0], inputs[1]);
                    if a.kind != b.kind || a.kind == Kind::Event {
                        return Err(message(&path, "crossing input type or unit mismatch"));
                    }
                    events.insert(id, json!({"field":a.name,"op":op,"right_field":b.name}));
                    Field {
                        kind: Kind::Event,
                        warmup: a.warmup.max(b.warmup) + 1,
                        name: id.to_owned(),
                    }
                }
            };
            plan.push(json!({"node":node,"unit":field.kind.name(),"scope":"asset","warmup_bars":field.warmup,"available_at":"bar_close","missing":"require_all"}));
            resolved = Some((id, field));
            break;
        }
        let Some((id, f)) = resolved else {
            return Err(message("nodes", "cycle in dependencies"));
        };
        pending.remove(id);
        fields.insert(id, f);
    }
    let mut signals = json!({});
    for name in ["entry", "exit"] {
        let id = graph[name].as_str().unwrap_or("");
        signals[name] = events
            .get(id)
            .ok_or_else(|| message(name, "expected boolean event node"))?
            .clone();
        used.insert(id);
    }
    if let Some(id) = fields.keys().find(|k| !used.contains(**k)) {
        return Err(message(id, "unused node"));
    }
    let semantics = json!({"contract":capabilities(),"order":plan,"signals":signals,"data":config["data"],"universe":config["universe"],"fill_model":config["fill_model"]});
    let hash = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&semantics).map_err(|e| e.to_string())?)
    );
    config.as_object_mut().unwrap().remove("strategy_blocks");
    config["computed_fields"] = json!(computed);
    config["signals"] = signals;
    Ok(Some(json!({"version":1,"plan_sha256":hash,"order":plan})))
}
