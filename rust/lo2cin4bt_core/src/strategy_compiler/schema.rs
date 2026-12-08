//! The vocabulary used by the checked-in authoring schemas.
use super::{invalid, CompileError};
use serde_json::Value;
use std::sync::LazyLock;

const STRATEGY: &str =
    include_str!("../../../../backtester/contracts/strategy/strategy-run.schema.json");
static SCHEMA: LazyLock<Value> =
    LazyLock::new(|| serde_json::from_str(STRATEGY).expect("strategy schema"));

pub(super) fn validate(value: &Value) -> Result<(), CompileError> {
    check(value, &SCHEMA, &SCHEMA, "strategy_run").map_err(invalid)
}

fn check(value: &Value, rule: &Value, root: &Value, path: &str) -> Result<(), String> {
    let error = |reason: &str| Err(format!("{path}: {reason}"));
    let accepts = |rule: &Value| check(value, rule, root, path).is_ok();
    if rule == false {
        return error("field is not allowed");
    }
    if let Some(reference) = rule["$ref"].as_str() {
        let target = reference
            .strip_prefix('#')
            .and_then(|p| root.pointer(p))
            .expect("local schema reference");
        check(value, target, root, path)?;
    }
    if let Some(kind) = rule["type"].as_str() {
        if !has_type(value, kind) {
            return error(&format!("expected {kind}"));
        }
    } else if let Some(types) = rule["type"].as_array() {
        if !types
            .iter()
            .filter_map(Value::as_str)
            .any(|k| has_type(value, k))
        {
            return error("incorrect value type");
        }
    }
    if rule
        .get("const")
        .is_some_and(|expected| !equal(value, expected))
        || rule["enum"]
            .as_array()
            .is_some_and(|items| !items.iter().any(|v| equal(value, v)))
    {
        return error("unsupported value");
    }
    for clause in ["anyOf", "oneOf", "allOf"] {
        if let Some(items) = rule[clause].as_array() {
            let count = items.iter().filter(|r| accepts(r)).count();
            let valid = match clause {
                "anyOf" => count > 0,
                "oneOf" => count == 1,
                _ => count == items.len(),
            };
            if !valid {
                return error(&format!("does not satisfy {clause}"));
            }
        }
    }
    if rule.get("not").is_some_and(accepts) {
        return error("disallowed combination");
    }
    if let Some(condition) = rule.get("if") {
        if let Some(consequence) = rule.get(if accepts(condition) { "then" } else { "else" }) {
            check(value, consequence, root, path)?;
        }
    }
    if let Some(map) = value.as_object() {
        if rule["minProperties"]
            .as_u64()
            .is_some_and(|n| map.len() < n as usize)
        {
            return error("too few fields");
        }
        for required in rule["required"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            if !map.contains_key(required) {
                return error(&format!("missing {required}"));
            }
        }
        for (name, item) in map {
            if let Some(rule) = rule["properties"]
                .get(name)
                .or_else(|| rule.get("additionalProperties"))
            {
                check(item, rule, root, &format!("{path}.{name}"))?;
            }
        }
    }
    if let Some(values) = value.as_array() {
        if rule["minItems"]
            .as_u64()
            .is_some_and(|n| values.len() < n as usize)
        {
            return error("too few items");
        }
        if let Some(item_rule) = rule.get("items") {
            for (i, item) in values.iter().enumerate() {
                check(item, item_rule, root, &format!("{path}[{i}]"))?;
            }
        }
    }
    if let Some(number) = value.as_f64() {
        if rule["minimum"].as_f64().is_some_and(|bound| number < bound)
            || rule["maximum"].as_f64().is_some_and(|bound| number > bound)
            || rule["exclusiveMinimum"]
                .as_f64()
                .is_some_and(|bound| number <= bound)
            || rule["exclusiveMaximum"]
                .as_f64()
                .is_some_and(|bound| number >= bound)
        {
            return error("number is outside the allowed range");
        }
    }
    if let Some(s) = value.as_str() {
        let len = s.chars().count();
        if rule["minLength"].as_u64().is_some_and(|n| len < n as usize)
            || rule["maxLength"].as_u64().is_some_and(|n| len > n as usize)
            || rule["pattern"].as_str().is_some_and(|p| !pattern(p, s))
        {
            return error("invalid string");
        }
    }
    Ok(())
}

fn equal(a: &Value, b: &Value) -> bool {
    a == b || (a.is_number() && b.is_number() && a.as_f64() == b.as_f64())
}

fn has_type(value: &Value, kind: &str) -> bool {
    match kind {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "number" => value.is_number(),
        "string" => value.is_string(),
        "boolean" => value.is_boolean(),
        "null" => value.is_null(),
        "integer" => value.as_f64().is_some_and(|f| f.fract() == 0.0),
        _ => false,
    }
}

fn pattern(rule: &str, s: &str) -> bool {
    let digit = |b: u8| b.is_ascii_digit();
    let lower = |b: u8| b.is_ascii_lowercase();
    let alpha = |b: u8| b.is_ascii_alphabetic();
    let alnum = |b: u8| b.is_ascii_alphanumeric();
    let hash = |s: &str| s.len() == 64 && s.bytes().all(|b| digit(b) || (b'a'..=b'f').contains(&b));
    let unsigned = |s: &str| {
        s.as_bytes()
            .first()
            .is_some_and(|b| (b'1'..=b'9').contains(b))
            && s.bytes().all(digit)
    };
    let date = |s: &str| {
        s.len() == 10
            && s.bytes().enumerate().all(|(i, b)| {
                if matches!(i, 4 | 7) {
                    b == b'-'
                } else {
                    digit(b)
                }
            })
    };
    match rule {
        r"^[^\u0000-\u001f\u007f]+$" => {
            !s.is_empty() && s.chars().all(|c| c > '\u{1f}' && c != '\u{7f}')
        }
        "^[A-Za-z]{3,12}$" => (3..=12).contains(&s.len()) && s.bytes().all(alpha),
        r"^[^|]+\|[^|]+\|[^|]+$" => {
            s.split('|').count() == 3 && s.split('|').all(|v| !v.is_empty())
        }
        "^[0-9]{4}-[0-9]{2}-[0-9]{2}$" => date(s),
        "^[a-z][a-z0-9_]*$" => {
            s.bytes().next().is_some_and(lower)
                && s.bytes().all(|b| lower(b) || digit(b) || b == b'_')
        }
        "^[0-9a-f]{64}$" => hash(s),
        "^[1-9][0-9]*$" => unsigned(s),
        "^20[0-9]{2}-[0-9]{2}-[0-9]{2}(?:T.*)?$" => {
            s.starts_with("20")
                && s.get(..10).is_some_and(date)
                && (s.len() == 10
                    || s.get(10..)
                        .is_some_and(|t| t.starts_with('T') && !t.contains('\n')))
        }
        "^[A-Za-z0-9][A-Za-z0-9._-]*$" => {
            s.bytes().next().is_some_and(alnum)
                && s.bytes().all(|b| alnum(b) || b"._-".contains(&b))
        }
        "^(0|[1-9][0-9]*)$" => s == "0" || unsigned(s),
        "^mdbv3-sha256-[0-9a-f]{64}$" => s.strip_prefix("mdbv3-sha256-").is_some_and(hash),
        "^[A-Za-z0-9_-]{1,80}$" => {
            (1..=80).contains(&s.len()) && s.bytes().all(|b| alnum(b) || b"_-".contains(&b))
        }
        "^[A-Z]{3}$" => s.len() == 3 && s.bytes().all(|b| b.is_ascii_uppercase()),
        _ => false,
    }
}
