use super::{ComputedFieldError, ComputedFieldSpec};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum TemporalRequirement {
    CalendarWindow {
        field: String,
        start_lag: usize,
        end_lag: usize,
    },
    Lag {
        field: String,
        periods: usize,
    },
    PreviousRow {
        field: String,
    },
    RollingWindow {
        field: String,
        periods: usize,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ComputedFieldNode {
    pub(crate) name: String,
    pub(crate) spec_index: usize,
    pub(crate) operation: String,
    pub(crate) raw_references: BTreeSet<String>,
    pub(crate) computed_references: BTreeSet<String>,
    unresolved_references: BTreeSet<String>,
    pub(crate) temporal_requirements: BTreeSet<TemporalRequirement>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct DependencyClosure {
    pub(crate) computed_fields: Vec<String>,
    pub(crate) raw_fields: Vec<String>,
    pub(crate) temporal_requirements: Vec<TemporalRequirement>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct DependencyPlan {
    initial_fields: BTreeSet<String>,
    nodes: Vec<ComputedFieldNode>,
    node_indices: BTreeMap<String, usize>,
}

pub(crate) trait ConditionReferenceSource {
    fn collect_dependency_references(
        &self,
        fields: &mut BTreeSet<String>,
        previous_fields: &mut BTreeSet<String>,
    );
}

impl ConditionReferenceSource for Value {
    fn collect_dependency_references(
        &self,
        fields: &mut BTreeSet<String>,
        previous_fields: &mut BTreeSet<String>,
    ) {
        collect_condition_references(self, fields, previous_fields);
    }
}

impl ConditionReferenceSource for crate::daily_rank::DailyRankConditionInput {
    fn collect_dependency_references(
        &self,
        fields: &mut BTreeSet<String>,
        previous_fields: &mut BTreeSet<String>,
    ) {
        let operator = self.op.as_deref().map(|op| op.trim().to_lowercase());
        for name in [
            self.field.as_deref(),
            self.left.as_deref(),
            self.right_field.as_deref(),
        ]
        .into_iter()
        .flatten()
        {
            let normalized = normalize(name);
            fields.insert(normalized.clone());
            if matches!(
                operator.as_deref(),
                Some("crosses_above")
                    | Some("cross_up")
                    | Some("crosses_below")
                    | Some("cross_down")
            ) {
                previous_fields.insert(normalized);
            }
        }
        for child in self.all.iter().chain(&self.any) {
            child.collect_dependency_references(fields, previous_fields);
        }
        if let Some(child) = &self.not {
            child.collect_dependency_references(fields, previous_fields);
        }
    }
}

impl DependencyPlan {
    pub(crate) fn from_specs(
        market_fields: &BTreeMap<String, Vec<f64>>,
        initial_fields: &[String],
        specs: &[ComputedFieldSpec],
    ) -> Result<Self, ComputedFieldError> {
        let mut namespace = initial_fields
            .iter()
            .map(|name| normalize(name))
            .collect::<BTreeSet<_>>();
        namespace.extend(market_fields.keys().map(|name| normalize(name)));
        let mut plan = Self::new(namespace);
        for (spec_index, spec) in specs.iter().enumerate() {
            plan.observe(spec_index, spec)?;
        }
        Ok(plan)
    }

    pub(crate) fn closure_for_roots(
        &self,
        roots: &[&str],
    ) -> Result<DependencyClosure, ComputedFieldError> {
        let mut visited = BTreeSet::new();
        let mut computed = BTreeSet::new();
        let mut raw = BTreeSet::new();
        let mut temporal = BTreeSet::new();
        for root in roots {
            self.visit(
                &normalize(root),
                &mut visited,
                &mut computed,
                &mut raw,
                &mut temporal,
            )?;
        }
        let mut computed_fields = self
            .nodes
            .iter()
            .filter(|node| computed.contains(&node.name))
            .map(|node| node.name.clone())
            .collect::<Vec<_>>();
        computed_fields.sort_by_key(|name| self.node_indices[name]);
        Ok(DependencyClosure {
            computed_fields,
            raw_fields: raw.into_iter().collect(),
            temporal_requirements: temporal.into_iter().collect(),
        })
    }

    pub(crate) fn closure_for_condition<C: ConditionReferenceSource>(
        &self,
        condition: &C,
    ) -> Result<DependencyClosure, ComputedFieldError> {
        let mut fields = BTreeSet::new();
        let mut previous_fields = BTreeSet::new();
        condition.collect_dependency_references(&mut fields, &mut previous_fields);
        let mut closure =
            self.closure_for_roots(&fields.iter().map(String::as_str).collect::<Vec<_>>())?;
        let mut temporal = closure
            .temporal_requirements
            .into_iter()
            .collect::<BTreeSet<_>>();
        for field in previous_fields {
            let name = normalize(&field);
            if !self.initial_fields.contains(&name) && !self.node_indices.contains_key(&name) {
                return Err(ComputedFieldError::UnknownField(name));
            }
            temporal.insert(TemporalRequirement::PreviousRow { field: name });
        }
        closure.temporal_requirements = temporal.into_iter().collect();
        Ok(closure)
    }

    pub(crate) fn observe_for_production(
        &mut self,
        spec_index: usize,
        spec: &ComputedFieldSpec,
    ) -> Result<(), ComputedFieldError> {
        self.observe(spec_index, spec)
    }

    fn new(initial_fields: BTreeSet<String>) -> Self {
        Self {
            initial_fields,
            ..Self::default()
        }
    }

    fn observe(
        &mut self,
        spec_index: usize,
        spec: &ComputedFieldSpec,
    ) -> Result<(), ComputedFieldError> {
        let name = normalize(&spec.name);
        if name.is_empty() {
            return Err(ComputedFieldError::InvalidParameter(
                "computed field name is required".to_string(),
            ));
        }
        if self.initial_fields.contains(&name) || self.node_indices.contains_key(&name) {
            return Err(ComputedFieldError::InvalidParameter(format!(
                "computed field name already exists: {name}"
            )));
        }
        let operation = normalize(&spec.op);
        let references = references_for_spec(&operation, spec)?;
        let mut raw_references = BTreeSet::new();
        let mut computed_references = BTreeSet::new();
        let mut unresolved_references = BTreeSet::new();
        for reference in references.names {
            if self.initial_fields.contains(&reference) {
                raw_references.insert(reference);
            } else if self.node_indices.contains_key(&reference) {
                computed_references.insert(reference);
            } else {
                unresolved_references.insert(reference);
            }
        }
        let node_index = self.nodes.len();
        self.nodes.push(ComputedFieldNode {
            name: name.clone(),
            spec_index,
            operation,
            raw_references,
            computed_references,
            unresolved_references,
            temporal_requirements: references.temporal_requirements,
        });
        self.node_indices.insert(name, node_index);
        Ok(())
    }

    pub(crate) fn validate_materialized_fields<T>(
        &self,
        fields: &BTreeMap<String, T>,
    ) -> Result<(), ComputedFieldError> {
        for node in &self.nodes {
            if !fields.contains_key(&node.name) {
                return Err(ComputedFieldError::UnknownField(node.name.clone()));
            }
        }
        Ok(())
    }

    pub(crate) fn node(&self, name: &str) -> Option<&ComputedFieldNode> {
        self.node_indices
            .get(&normalize(name))
            .and_then(|index| self.nodes.get(*index))
    }

    fn visit(
        &self,
        name: &str,
        visited: &mut BTreeSet<String>,
        computed: &mut BTreeSet<String>,
        raw: &mut BTreeSet<String>,
        temporal: &mut BTreeSet<TemporalRequirement>,
    ) -> Result<(), ComputedFieldError> {
        if self.initial_fields.contains(name) {
            raw.insert(name.to_string());
            return Ok(());
        }
        let Some(node_index) = self.node_indices.get(name).copied() else {
            return Err(ComputedFieldError::UnknownField(name.to_string()));
        };
        if !visited.insert(name.to_string()) {
            return Ok(());
        }
        let node = &self.nodes[node_index];
        if let Some(unknown) = node.unresolved_references.iter().next() {
            return Err(ComputedFieldError::UnknownField(unknown.clone()));
        }
        computed.insert(node.name.clone());
        temporal.extend(node.temporal_requirements.iter().cloned());
        for reference in &node.computed_references {
            self.visit(reference, visited, computed, raw, temporal)?;
        }
        raw.extend(node.raw_references.iter().cloned());
        Ok(())
    }
}

#[derive(Debug, Default)]
struct SpecReferences {
    names: BTreeSet<String>,
    temporal_requirements: BTreeSet<TemporalRequirement>,
}

fn references_for_spec(
    operation: &str,
    spec: &ComputedFieldSpec,
) -> Result<SpecReferences, ComputedFieldError> {
    let supported = operation == "return.period_to_date" || operation.starts_with("indicator.")
        || operation.starts_with("rolling.")
        || operation.starts_with("math.")
        || operation.starts_with("transform.")
        || super::cross_asset::is_cross_asset(operation)
        || operation.starts_with("cross_section.");
    if !supported {
        return Err(ComputedFieldError::UnsupportedOperation(
            operation.to_string(),
        ));
    }
    let mut references = SpecReferences::default();
    if let Some(source) = &spec.source {
        references.names.insert(normalize(source));
    }
    match operation {
        op if super::cross_asset::is_cross_asset(op) => {
            references.names.insert(spec.cross_asset.source().to_owned());
        }
        "indicator.formula" => {
            references.names.extend(spec.formula_inputs()?.into_iter().map(str::to_owned));
        }
        "indicator.atr" => {
            for source in [&spec.high_source, &spec.low_source, &spec.close_source].into_iter().flatten() {
                references.names.insert(normalize(source));
            }
        }
        "rolling.correlation" => {
            if let Some(source) = &spec.right_source {
                references.names.insert(normalize(source));
            }
        }
        "math.add" | "math.subtract" | "math.multiply" | "math.divide" => {
            if let Some(source) = &spec.right_source {
                references.names.insert(normalize(source));
            }
        }
        "transform.where" => {
            for source in [&spec.right_source, &spec.true_source, &spec.false_source].into_iter().flatten() {
                references.names.insert(normalize(source));
            }
        }
        "transform.lag" => {
            if let Some(source) = &spec.source {
                if let Some(periods) = spec.period {
                    references
                        .temporal_requirements
                        .insert(TemporalRequirement::Lag {
                            field: normalize(source),
                            periods,
                        });
                }
            }
        }
        "indicator.calendar_return" => {
            if let (Some(start_lag), Some(end_lag), Some(source)) =
                (spec.start_lag, spec.end_lag, spec.source.as_deref())
            {
                references
                    .temporal_requirements
                    .insert(TemporalRequirement::CalendarWindow {
                        field: normalize(source),
                        start_lag,
                        end_lag,
                    });
            }
        }
        _ => {}
    }
    if let Some(periods) = spec.period {
        if operation.starts_with("indicator.") || operation.starts_with("rolling.") {
            for source in &references.names {
                references
                    .temporal_requirements
                    .insert(TemporalRequirement::RollingWindow {
                        field: source.clone(),
                        periods,
                    });
            }
        }
    }
    Ok(references)
}

fn collect_condition_references(
    value: &Value,
    fields: &mut BTreeSet<String>,
    previous_fields: &mut BTreeSet<String>,
) {
    for key in ["field", "left", "right_field"] {
        if let Some(name) = value.get(key).and_then(Value::as_str) {
            let normalized = normalize(name);
            fields.insert(normalized.clone());
            if matches!(
                value
                    .get("op")
                    .and_then(Value::as_str)
                    .map(|op| op.trim().to_lowercase())
                    .as_deref(),
                Some("crosses_above")
                    | Some("cross_up")
                    | Some("crosses_below")
                    | Some("cross_down")
            ) {
                previous_fields.insert(normalized);
            }
        }
    }
    for key in ["all", "any", "nodes"] {
        if let Some(children) = value.get(key).and_then(Value::as_array) {
            for child in children {
                collect_condition_references(child, fields, previous_fields);
            }
        }
    }
    for key in ["not", "node", "left", "right"] {
        if let Some(child) = value.get(key).filter(|v| v.is_object()) {
            collect_condition_references(child, fields, previous_fields);
        }
    }
}

fn normalize(name: &str) -> String {
    name.trim().to_lowercase()
}
