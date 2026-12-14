//! Immutable point-in-time input. Source bytes travel with the request, never
//! reopened on replay. All availability comparisons use integer UTC nanoseconds.
use crate::bar_aggregation::parse_utc_nanos;
use crate::engine_request::EngineRequestV2;
use crate::strategy_sources::digest;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    schema_version: String,
    rows: Vec<Row>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
    entity_id: String,
    symbol: String,
    metric_name: String,
    value: f64,
    period_end: String,
    first_known_at: String,
    effective_at: Option<String>,
    revision_id: String,
    superseded_at: Option<String>,
    constituent_active: bool,
    delisted_at: Option<String>,
}

#[derive(Debug, PartialEq)]
pub struct Observation<'a> {
    pub entity_id: &'a str,
    pub symbol: &'a str,
    pub metric_name: &'a str,
    pub value: f64,
    pub period_end: &'a str,
    pub revision_id: &'a str,
    pub first_known_at: &'a str,
    pub effective_at: &'a str,
}

struct Version {
    row: Row,
    known: i64,
    start: i64,
    end: Option<i64>,
}

#[derive(PartialEq)]
struct Status {
    symbol: String,
    active: bool,
}

#[derive(Default)]
struct Entity {
    status: BTreeMap<i64, Status>,
    delisted: Option<i64>,
    // A late restatement for an older period must never replace a newer period.
    metrics: BTreeMap<String, BTreeMap<String, Vec<Version>>>,
}

impl Entity {
    fn symbol(&self, at: i64) -> Option<&str> {
        let (_, status) = self.status.range(..=at).next_back()?;
        (status.active && self.delisted.is_none_or(|t| at < t)).then_some(&status.symbol)
    }
    fn latest(&self, name: &str, at: i64) -> Option<&Row> {
        for versions in self.metrics.get(name)?.values().rev() {
            let n = versions.partition_point(|v| v.start <= at);
            if n != 0 {
                let current = &versions[n - 1];
                return current
                    .end
                    .is_none_or(|end| at < end)
                    .then_some(&current.row);
            }
        }
        None
    }
}

pub struct Panel {
    entities: BTreeMap<String, Entity>,
}

pub(crate) fn utc(s: &str) -> Result<i64, String> {
    if !s.is_ascii() {
        return Err("non-ASCII UTC timestamp".into());
    }
    parse_utc_nanos(s).map_err(|e| e.to_string())
}

impl Panel {
    pub fn parse(bytes: &[u8]) -> Result<Self, String> {
        let doc: Document =
            serde_json::from_slice(bytes).map_err(|e| format!("panel_pit.v1: {e}"))?;
        if doc.schema_version != "panel_pit.v1" || doc.rows.is_empty() {
            return Err("expected nonempty panel_pit.v1".into());
        }
        let mut entities = BTreeMap::<String, Entity>::new();
        for row in doc.rows {
            if [
                &row.entity_id,
                &row.symbol,
                &row.metric_name,
                &row.revision_id,
            ]
            .iter()
            .any(|v| v.is_empty() || v.trim() != v.as_str())
                || !row.value.is_finite()
            {
                return Err("invalid panel identity or value".into());
            }
            crate::exchange_calendar::parse_strict_iso_date(&row.period_end)?;
            let known = utc(&row.first_known_at)?;
            let start = known.max(
                row.effective_at
                    .as_deref()
                    .map(utc)
                    .transpose()?
                    .unwrap_or(known),
            );
            let end = row.superseded_at.as_deref().map(utc).transpose()?;
            if end.is_some_and(|end| end <= start) {
                return Err("empty revision validity interval".into());
            }
            let entity = entities.entry(row.entity_id.clone()).or_default();
            if let Some(delisted) = row.delisted_at.as_deref().map(utc).transpose()? {
                let when = delisted.max(start);
                entity.delisted = Some(entity.delisted.map_or(when, |old| old.min(when)));
            }
            let status = Status {
                symbol: row.symbol.clone(),
                active: row.constituent_active,
            };
            if entity.status.get(&start).is_some_and(|s| *s != status) {
                return Err("ambiguous entity status at decision instant".into());
            }
            entity.status.insert(start, status);
            entity
                .metrics
                .entry(row.metric_name.clone())
                .or_default()
                .entry(row.period_end.clone())
                .or_default()
                .push(Version {
                    row,
                    known,
                    start,
                    end,
                });
        }
        for versions in entities
            .values_mut()
            .flat_map(|e| e.metrics.values_mut())
            .flat_map(|m| m.values_mut())
        {
            versions.sort_by_key(|v| v.start);
            let mut ids = BTreeSet::new();
            if versions.iter().any(|v| !ids.insert(&v.row.revision_id))
                || versions.windows(2).any(|pair| {
                    pair[0].start == pair[1].start
                        || pair[0].end.is_some_and(|end| end > pair[1].start)
                        || pair[0].known >= pair[1].known
                })
            {
                return Err("ambiguous panel revision chain".into());
            }
        }
        Ok(Self { entities })
    }

    pub fn as_of(&self, decision_time_utc: &str) -> Result<Vec<Observation<'_>>, String> {
        let at = utc(decision_time_utc)?;
        let mut rows = Vec::new();
        for entity in self.entities.values() {
            let Some(symbol) = entity.symbol(at) else {
                continue;
            };
            for name in entity.metrics.keys() {
                if let Some(r) = entity.latest(name, at) {
                    rows.push(Observation {
                        entity_id: &r.entity_id,
                        symbol,
                        metric_name: name,
                        value: r.value,
                        period_end: &r.period_end,
                        revision_id: &r.revision_id,
                        first_known_at: &r.first_known_at,
                        effective_at: r.effective_at.as_deref().unwrap_or(&r.first_known_at),
                    });
                }
            }
        }
        Ok(rows)
    }

    pub fn median(&self, metric: &str, decision_time_utc: &str) -> Result<Option<f64>, String> {
        let mut values: Vec<_> = self
            .as_of(decision_time_utc)?
            .iter()
            .filter(|r| r.metric_name == metric)
            .map(|r| r.value)
            .collect();
        values.sort_by(f64::total_cmp);
        let mid = values.len() / 2;
        Ok(values.get(mid).map(|v| {
            if values.len() % 2 == 0 {
                values[mid - 1].midpoint(*v)
            } else {
                *v
            }
        }))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FrozenPanel {
    pub path: String,
    pub sha256: String,
    pub fields: BTreeMap<String, String>,
    pub source_json: String,
}

fn confined(path: &str) -> Result<(), String> {
    if !path.starts_with("workspace/datasets/")
        || path.contains(['\\', ':', '\0'])
        || path
            .split('/')
            .any(|p| p.is_empty() || p == "." || p.ends_with(['.', ' ']))
    {
        return Err("panel path must be confined to workspace/datasets/".into());
    }
    Ok(())
}

pub(crate) fn freeze(root: &Path, spec: &serde_json::Value) -> Result<FrozenPanel, String> {
    let path = spec["path"].as_str().ok_or("missing panel path")?;
    confined(path)?;
    let root = root.canonicalize().map_err(|e| e.to_string())?;
    let file = root.join(path).canonicalize().map_err(|e| e.to_string())?;
    if !file.starts_with(root.join("workspace/datasets")) || !file.is_file() {
        return Err("panel path escaped workspace/datasets/".into());
    }
    let source = std::fs::read_to_string(file).map_err(|e| e.to_string())?;
    if spec["sha256"] != digest(source.as_bytes()) {
        return Err("panel SHA-256 mismatch".into());
    }
    let mut frozen = spec.clone();
    frozen["source_json"] = source.into();
    serde_json::from_value(frozen).map_err(|e| e.to_string())
}

impl FrozenPanel {
    pub(crate) fn validate(&self, r: &EngineRequestV2) -> Result<(), String> {
        confined(&self.path)?;
        if digest(self.source_json.as_bytes()) != self.sha256 || self.fields.is_empty() {
            return Err("panel SHA-256 mismatch or empty fields".into());
        }
        let panel = Panel::parse(self.source_json.as_bytes())?;
        let plan = &r.strategy.decision_plan;
        for (alias, metric) in &self.fields {
            if !alias.starts_with("pit_")
                || alias == "pit_active"
                || alias.len() == 4
                || !alias
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
                || !panel
                    .entities
                    .values()
                    .any(|e| e.metrics.contains_key(metric))
            {
                return Err(format!("invalid panel field or unknown metric: {alias}"));
            }
        }
        if r.data_requirements
            .external_features
            .iter()
            .any(|f| self.contains(&f.feature_id))
            || plan.computed_fields.iter().any(|v| {
                v["name"]
                    .as_str()
                    .is_some_and(|s| self.contains(&s.to_lowercase()))
            })
        {
            return Err("panel field collision".into());
        }
        Ok(())
    }
    pub(crate) fn contains(&self, name: &str) -> bool {
        name == "pit_active" || self.fields.contains_key(name)
    }
    pub(crate) fn project(
        &self,
        calendar_id: &str,
        symbols: &[String],
        times: &[i64],
        fields: &mut BTreeMap<String, Vec<f64>>,
    ) -> Result<(), String> {
        let panel = Panel::parse(self.source_json.as_bytes())?;
        let width = symbols.len();
        let key: fn(&str) -> &str = if calendar_id == "XBSP" {
            crate::static_exchange_calendars::xbsp::instrument_key
        } else {
            |s| s
        };
        let cols: BTreeMap<_, _> = symbols
            .iter()
            .enumerate()
            .map(|(i, s)| (key(s), i))
            .collect();
        // A price column cannot safely carry shares or lagged factors between
        // two issuers which used the same ticker at different points in time.
        let mut owners = vec![None; width];
        let mut active = vec![0.; width * times.len()];
        let mut outputs: Vec<_> = self
            .fields
            .iter()
            .map(|(k, m)| (k, m, vec![f64::NAN; active.len()]))
            .collect();
        for (i, &at) in times.iter().enumerate() {
            for (id, e) in &panel.entities {
                let Some(&col) = e.symbol(at).and_then(|s| cols.get(key(s))) else {
                    continue;
                };
                let idx = i * width + col;
                if owners[col].replace(id).is_some_and(|prior| prior != id) {
                    return Err("multiple persistent entity IDs share one execution symbol".into());
                }
                active[idx] = 1.;
                for (_, metric, values) in &mut outputs {
                    if let Some(r) = e.latest(metric, at) {
                        values[idx] = r.value;
                    }
                }
            }
        }
        fields.insert("pit_active".into(), active);
        for (k, _, v) in outputs {
            fields.insert(k.clone(), v);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn historical_class_binding_does_not_splice_a_recycled_ticker() {
        let first = "2024-01-02T20:00:00Z";
        let second = "2024-01-03T20:00:00Z";
        let row = |id: &str, known: &str| {
            json!({"entity_id":id,"symbol":"ABCD3","value":100.,
            "metric_name":"cap","period_end":"2023-12-31","first_known_at":known,
            "revision_id":"initial","constituent_active":true})
        };
        let mut old = row("old", first);
        old["delisted_at"] = json!(second);
        let source_json =
            json!({"schema_version":"panel_pit.v1","rows":[old,row("new",second)]}).to_string();
        let frozen = FrozenPanel {
            path: "workspace/datasets/classes.json".into(),
            sha256: digest(source_json.as_bytes()),
            source_json,
            fields: BTreeMap::from([("pit_cap".into(), "cap".into())]),
        };
        let mut output = BTreeMap::new();
        let symbols = ["ABCD3.SA".into(), "ABCD4.SA".into()];
        let cutoffs = [utc(first).unwrap(), utc(second).unwrap()];
        frozen
            .project("XBSP", &symbols, &cutoffs[..1], &mut output)
            .unwrap();
        assert_eq!(output["pit_active"], vec![1., 0.]);
        assert!(output["pit_cap"][1].is_nan());
        assert!(frozen
            .project("XBSP", &symbols, &cutoffs, &mut output)
            .is_err());
    }
}
