//! A decision schedules an entry and a flat or explicitly restored exit target.
use super::*;
use crate::exchange_calendar::ExchangeCalendar;
use chrono::NaiveDate;
use serde::Deserialize;

#[cfg(test)]
#[path = "window_checks.rs"]
mod window_checks;

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Operand {
    Constant {
        value: f64,
    },
    Feature {
        field: String,
        symbol: Option<String>,
    },
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Predicate {
    All {
        all: Vec<Predicate>,
    },
    Any {
        any: Vec<Predicate>,
    },
    Compare {
        left: Operand,
        compare: Comparison,
        right: Operand,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Comparison {
    Gt,
    Ge,
    Lt,
    Le,
    Eq,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Allocation {
    Fixed {
        weights: BTreeMap<String, Value>,
    },
    Conditional {
        when: Predicate,
        weights_if_true: BTreeMap<String, Value>,
        weights_if_false: BTreeMap<String, Value>,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Window {
    #[serde(rename = "op")]
    _operation: WindowOperation,
    target: Allocation,
    restore: Option<Restore>,
    exit_anchor: ExitAnchor,
    #[serde(default)]
    announcements: Vec<Announcement>,
    missing: MissingPolicy,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Restore {
    version: u32,
    weights: BTreeMap<String, Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ExitAnchor {
    Entry,
    MonthEnd,
    AnnouncedEnd,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Announcement {
    event_id: String,
    published_at: String,
    start: String,
    end: String,
}

pub(in crate::engine_runtime) fn check_session_sequence(labels: &[String], calendar: &ExchangeCalendar) -> Result<(), EngineRuntimeError> {
    let mut previous: Option<NaiveDate> = None;
    for label in labels {
        let date = crate::exchange_calendar::parse_strict_iso_date(label).map_err(error)?;
        if !calendar.is_trading_day(date) { return Err(error("non-session in financial window")); }
        if let Some(prior) = previous {
            let mut next = prior.succ_opt().ok_or_else(|| error("session overflow"))?;
            while !calendar.is_trading_day(next) {
                next = next.succ_opt().ok_or_else(|| error("session overflow"))?;
            }
            if next != date { return Err(error("missing official market session")); }
        }
        previous = Some(date);
    }
    Ok(())
}

type PublishedWindows<'a> = BTreeMap<String, Vec<(i64, String, &'a Announcement)>>;

fn published_windows<'a>(
    announcements: &'a [Announcement],
    calendar: &ExchangeCalendar,
) -> Result<PublishedWindows<'a>, EngineRuntimeError> {
    let mut schedules: BTreeMap<String, Vec<_>> = BTreeMap::new();
    for event in announcements {
        let start = crate::exchange_calendar::parse_strict_iso_date(&event.start).map_err(error)?;
        let end = crate::exchange_calendar::parse_strict_iso_date(&event.end).map_err(error)?;
        if event.event_id.trim().is_empty() || start > end || !calendar.is_trading_day(end) {
            return Err(error("invalid announced event identity or dates"));
        }
        let mut entry = start.pred_opt().ok_or_else(|| error("event date underflow"))?;
        while !calendar.is_trading_day(entry) {
            entry = entry.pred_opt().ok_or_else(|| error("event date underflow"))?;
        }
        let published = parse_utc_nanos(&event.published_at).map_err(error)?;
        schedules.entry(event.event_id.clone()).or_default().push((published, entry.to_string(), event));
    }
    for revisions in schedules.values_mut() {
        revisions.sort_by_key(|r| r.0);
        if revisions.windows(2).any(|r| r[0].0 == r[1].0) {return Err(error("ambiguous event revision"));}
    }
    Ok(schedules)
}
#[derive(Deserialize)]
enum WindowOperation {
    #[serde(rename = "target.event_window")]
    Compile,
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum MissingPolicy {
    RequireAllInputs,
}

struct Observation {
    value: Option<f64>,
    evidence: Value,
}

type Observe<'a> = dyn Fn(&str, Option<&str>) -> Result<Observation, EngineRuntimeError> + 'a;

impl Operand {
    fn read(
        &self,
        observe: &Observe<'_>,
        inputs: &mut Vec<Value>,
    ) -> Result<Option<f64>, EngineRuntimeError> {
        match self {
            Self::Constant { value } => Ok(Some(*value)),
            Self::Feature { field, symbol } => {
                let observation = observe(field, symbol.as_deref())?;
                inputs.push(json!({"field":field,"symbol":symbol,"value":observation.value,"clock":observation.evidence}));
                Ok(observation.value.filter(|v| v.is_finite()))
            }
        }
    }
}

impl Predicate {
    fn validate_fields(&self,request:&EngineRequestV2)->Result<(),EngineRuntimeError>{
        match self {
            Self::All {all:nodes} | Self::Any {any:nodes}=>{
                if nodes.is_empty(){return Err(error("empty event window predicate"));}
                for node in nodes {node.validate_fields(request)?;}
            }
            Self::Compare {left,right,..}=>for operand in [left,right] {
                if let Operand::Feature {field,symbol}=operand {
                    let ext=request.data_requirements.external_features.iter().any(|f| &f.feature_id==field);
                    let computed=request.strategy.decision_plan.computed_fields.iter().find(|f|f["name"].as_str()==Some(field.as_str()));
                    let reference=ext||computed.is_some_and(|f|f["evaluation_domain"]["kind"]=="reference_stream");
                    if !ext && computed.is_none() && !matches!(field.as_str(),"open"|"high"|"low"|"close"|"volume"){
                        return Err(error(format!("unknown event window field {field}")));
                    }
                    let symbols=&request.data_requirements.symbols;
                    if symbol.as_ref().is_some_and(|s|!symbols.contains(s)) || symbol.is_none() && symbols.len()>1 && !reference {
                        return Err(error(format!("event window requires a valid symbol for {field}")));
                    }
                }
            }
        }
        Ok(())
    }
    fn evaluate(
        &self,
        observe: &Observe<'_>,
        inputs: &mut Vec<Value>,
    ) -> Result<Option<bool>, EngineRuntimeError> {
        match self {
            Self::All { all: children } | Self::Any { any: children } => {
                if children.is_empty() {
                    return Err(error("empty event window predicate"));
                }
                let all = matches!(self, Self::All { .. });
                let mut result = Some(all);
                // Every operand is required, even when another operand determined the Boolean result.
                for child in children {
                    result = result
                        .zip(child.evaluate(observe, inputs)?)
                        .map(|(left, right)| if all { left && right } else { left || right });
                }
                Ok(result)
            }
            Self::Compare {
                left,
                compare,
                right,
            } => Ok(left
                .read(observe, inputs)?
                .zip(right.read(observe, inputs)?)
                .map(|(a, b)| match compare {
                    Comparison::Gt => a > b,
                    Comparison::Ge => a >= b,
                    Comparison::Lt => a < b,
                    Comparison::Le => a <= b,
                    Comparison::Eq => a == b,
                })),
        }
    }
}

impl Allocation {
    fn validate(&self, symbols: &[String], fully_invested: bool) -> Result<(), EngineRuntimeError> {
        let branches = match self {
            Self::Fixed { weights } => vec![weights],
            Self::Conditional {
                weights_if_true,
                weights_if_false,
                ..
            } => vec![weights_if_true, weights_if_false],
        };
        for weights in branches {
            if weights.is_empty() {
                return Err(error("event window target requires weights"));
            }
            let (mut total, mut scale) = (0_i128, 1_i128);
            for (symbol, raw) in weights {
                if !symbols.contains(symbol) {
                    return Err(error("unknown entry in event window target symbols"));
                }
                let w =
                    crate::cash_execution_matcher::ExactWeight::from_json(raw).map_err(error)?;
                if w.numerator < 0 || w.numerator > w.denominator {
                    return Err(error("invalid event window weight"));
                }
                let denom = i128::from(w.denominator);
                let (mut a, mut b) = (scale, denom);
                while b != 0 {
                    (a, b) = (b, a % b);
                }
                let overflow =
                    || error("event window weight precision exceeds exact accounting range");
                total = total
                    .checked_mul(denom / a)
                    .and_then(|left| {
                        i128::from(w.numerator)
                            .checked_mul(scale / a)
                            .and_then(|right| left.checked_add(right))
                    })
                    .ok_or_else(overflow)?;
                scale = scale.checked_mul(denom / a).ok_or_else(overflow)?;
                if total > scale {
                    return Err(error("event window gross target exceeds one"));
                }
            }
            if fully_invested && (total != scale || weights.len() != symbols.len()) {
                return Err(error("restore weights must cover all assets and sum to one"));
            }
        }
        Ok(())
    }
    fn resolve<'a>(
        &'a self,
        observe: &Observe<'_>,
        inputs: &mut Vec<Value>,
    ) -> Result<Option<&'a BTreeMap<String, Value>>, EngineRuntimeError> {
        match self {
            Self::Fixed { weights } => Ok(Some(weights)),
            Self::Conditional {
                when,
                weights_if_true,
                weights_if_false,
            } => Ok(when.evaluate(observe, inputs)?.map(|take| {
                if take {
                    weights_if_true
                } else {
                    weights_if_false
                }
            })),
        }
    }
}

fn phase_name(phase:Phase)->&'static str {
    match phase { Phase::Open=>"open",Phase::Close=>"close" }
}

fn phase(action: &Value) -> Result<Phase, EngineRuntimeError> {
    match action["price"].as_str() {
        Some("open") => Ok(Phase::Open),
        Some("close") => Ok(Phase::Close),
        _ => Err(error("event window action.price must be open or close")),
    }
}

fn offset(action: &Value) -> Result<usize, EngineRuntimeError> {
    action["offset_bars"]
        .as_u64()
        .and_then(|n| usize::try_from(n).ok())
        .ok_or_else(|| error("event window action.offset_bars must be a nonnegative integer"))
}

// An opening allocation has a first-session return. The prior label is a
// metric baseline only and does not supply a price, signal or execution bar.
pub(in crate::engine_runtime) fn opening_anchor(request:&EngineRequestV2, labels:&[String]) -> Result<Option<String>,EngineRuntimeError>{
    if request.strategy.decision_plan.rebalance["event_window"]["restore"]["version"] != 1 {
        return Ok(None);
    }
    let calendars=crate::exchange_calendar::resolve_asset_calendars(&request.data_requirements).map_err(error)?;
    let cal=calendars.first().ok_or_else(||error("missing opening calendar"))?;
    let first=labels.first().ok_or_else(||error("missing opening session"))?;
    let mut day=NaiveDate::parse_from_str(first,"%Y-%m-%d").map_err(error)?;
    loop {
        day=day.pred_opt().ok_or_else(||error("opening calendar underflow"))?;
        if cal.is_trading_day(day){return Ok(Some(day.to_string()))}
    }
}

fn month_end(cal: &ExchangeCalendar, label: &str) -> Result<String, EngineRuntimeError> {
    let mut day = NaiveDate::parse_from_str(label, "%Y-%m-%d").map_err(error)?;
    while !cal.is_month_end_trading_day(day) {
        day = day
            .succ_opt()
            .ok_or_else(|| error("calendar month end out of range"))?;
    }
    Ok(day.to_string())
}

struct WindowContract {
    rule:Window, entry_phase:Phase, exit_phase:Phase, entry_offset:usize, exit_offset:usize,
}

fn window_contract(request:&EngineRequestV2)->Result<WindowContract,EngineRuntimeError>{
    let decision = &request.strategy.decision_plan;
    let rule: Window =
        serde_json::from_value(decision.rebalance["event_window"].clone()).map_err(error)?;
    rule.target.validate(&request.data_requirements.symbols, false)?;
    let raw = &decision.rebalance["event_window"];
    let weight_matrix = request.workflow.workflow_id == crate::config::WorkflowId::ParameterMatrix
        && request.simulation.account.balance_mode == crate::engine_request::BalanceMode::PortfolioWeightsV1;
    if (!weight_matrix && request.workflow.workflow_id != crate::config::WorkflowId::SingleBacktest)
        || request.simulation.perpetual_execution_spec.is_some()
        || request.simulation.cash_quantity_capability.as_ref().is_some_and(|c|c["schema_version"]!="cash_quantity_execution.v4")
        || matches!(rule.exit_anchor, ExitAnchor::AnnouncedEnd) != raw.get("announcements").is_some() {
        return Err(error("invalid workflow, account model or announcement history for event window"));
    }
    if let Allocation::Conditional {when,..}=&rule.target { when.validate_fields(request)?; }
    let MissingPolicy::RequireAllInputs = rule.missing;
    let actions = request.simulation.fill_model["actions"]
        .as_array()
        .ok_or_else(|| error("event window actions required"))?;
    let named = |name: &str| {
        actions
            .iter()
            .find(|a| a["signal"] == name)
            .ok_or_else(|| error("missing event window action"))
    };
    let entry = named("entry")?;
    let exit = named("exit")?;
    let (ep, xp) = (phase(entry)?, phase(exit)?);
    let (ed, xd) = (offset(entry)?, offset(exit)?);
    let exit_action = if let Some(restore) = &rule.restore {
        if restore.version != 1 || !matches!(rule.exit_anchor, ExitAnchor::MonthEnd)
            || decision.rebalance["trigger"]["op"] != "calendar.month_nth_trading_day"
            || ep != Phase::Open || xp != Phase::Close || ed != 1 {
            return Err(error("restore v1 requires monthly signal, next open and month-end close"));
        }
        Allocation::Fixed { weights: restore.weights.clone() }
            .validate(&request.data_requirements.symbols, true)?;
        "set_target_weights"
    } else {
        if raw.get("restore").is_some() { return Err(error("invalid restore contract")); }
        "flatten"
    };
    if actions.len() != 2
        || entry["action"] != "set_target_weights"
        || exit["action"] != exit_action
        || entry.get("weights").is_some()
        || exit.get("weights").is_some()
        || ed == 0
        || match rule.exit_anchor {
            ExitAnchor::MonthEnd | ExitAnchor::AnnouncedEnd => xd != 0,
            ExitAnchor::Entry => xd == 0,
        }
    {
        return Err(error(
            "invalid event window actions, offsets or target source",
        ));
    }
    Ok(WindowContract {rule,entry_phase:ep,exit_phase:xp,entry_offset:ed,exit_offset:xd})
}

pub(crate) fn validate_window_contract(request:&EngineRequestV2)->Result<(),EngineRuntimeError>{
    window_contract(request).map(|_| ())
}

pub(in crate::engine_runtime) fn compile(
    request: &EngineRequestV2,
    bundle: &RuntimeMarketDataBundle,
    labels: &[String],
    audit: &mut Vec<Value>,
) -> Result<Vec<Vec<CashSessionIntent>>, EngineRuntimeError> {
    let decision = &request.strategy.decision_plan;
    let WindowContract {rule,entry_phase:ep,exit_phase:xp,entry_offset:ed,exit_offset:xd}=window_contract(request)?;
    let calendars = crate::exchange_calendar::resolve_asset_calendars(&request.data_requirements)
        .map_err(error)?;
    let cal = calendars
        .first()
        .ok_or_else(|| error("event calendar missing"))?;
    if calendars.iter().any(|c| c != cal) {
        return Err(error("event window requires one execution calendar"));
    }
    let trigger = &decision.rebalance["trigger"];
    let op = trigger["op"]
        .as_str()
        .ok_or_else(|| error("event window trigger required"))?;
    let flags = request_schedule(request, labels, op)?;
    let frame = read_bundle_table(bundle, "close")?;
    let times = bundle_time_strings(bundle, &frame)?;
    let dates = official_session_labels(bundle, &frame, &times)?;
    let prices = close_prices(&frame, &bundle.symbols)?;
    let close: Vec<_> = (0..dates.len())
        .flat_map(|r| prices.iter().map(move |col| col[r]))
        .collect();
    let specs = feature_specs(request)?;
    let mut names = required_market_field_names(std::iter::once(request));
    let mut refs = BTreeMap::new();
    for field in &decision.computed_fields {
        if let (Some(name), Some(id)) = (
            field["name"].as_str(),
            field["evaluation_domain"]["feature_id"].as_str(),
        ) {
            names.insert(name.to_owned());
            refs.insert(name.to_owned(), id.to_owned());
        }
    }
    for feature in &request.data_requirements.external_features {
        names.insert(feature.feature_id.clone());
        refs.insert(feature.feature_id.clone(), feature.feature_id.clone());
    }
    let market = feature_market_fields(bundle, &frame, names)?;
    let fields = crate::daily_rank::compute_feature_fields_with_dates_calendars_and_market_fields(
        &close,
        &market,
        &dates,
        dates.len(),
        bundle.symbols.len(),
        &specs,
        Some(&calendars),
    )
    .map_err(error)?;
    let timeline = read_bundle_table(bundle, &bundle.execution_stream.timeline_table)?;
    let clocks = crate::computed_fields::availability::decision_clocks(
        &timeline, &bundle.symbols, &dates, &specs, &fields, &calendars,
    ).map_err(error)?;
    let seed = evaluation_seed_context_for_effective_context(
        request,
        bundle.effective_scoring_context.as_ref(),
    )?;
    let histories = bundle
        .window_reference_histories(request, seed.as_ref())
        .map_err(error)?;
    let sessions: BTreeMap<_, _> = bundle
        .session_windows
        .iter()
        .map(|s| (s.session_label.as_str(), s))
        .collect();
    let symbols = &bundle.symbols;
    let mut result = vec![Vec::new(); labels.len()];
    if let (Some(restore), Some(first)) = (&rule.restore, labels.first()) {
        check_session_sequence(labels, cal)?;
        let opening = sessions.get(first.as_str()).ok_or_else(|| error("missing initial auction"))?;
        let initial = json!({"status":"initial_allocation","entry_session":first,
            "entry_timestamp":opening.open_timestamp,"target_weights":restore.weights});
        result[0].push(cash_intent(Phase::Open, true, restore.weights.clone(),
            "event_window_initial", initial.clone()));
        audit.push(initial);
    }
    if !rule.announcements.is_empty() { check_session_sequence(labels, cal)?; }
    let schedules = published_windows(&rule.announcements, cal)?;
    if matches!(rule.exit_anchor, ExitAnchor::AnnouncedEnd) == schedules.is_empty() {
        return Err(error("announced_end requires announcements exclusively"));
    }
    let mut frozen = std::collections::BTreeSet::new();
    let mut last_exit = None;
    for (d, _) in flags.iter().enumerate().filter(|(_, flag)| **flag) {
        let signal = &labels[d];
        let Some(e) = d.checked_add(ed).filter(|i| *i < labels.len()) else {
            audit.push(json!({"decision_session":signal,"status":"entry_outside_window"}));
            continue;
        };
        if rule.restore.is_some() && labels[e].get(..7) != signal.get(..7) {
            audit.push(json!({"decision_session":signal,"status":"no_entry_in_month"}));
            continue;
        }
        let mut publication = None;
        let x = match rule.exit_anchor {
            ExitAnchor::AnnouncedEnd => {
                let close = sessions.get(signal.as_str()).ok_or_else(|| error("event decision clock missing"))?;
                let cutoff = parse_utc_nanos(&close.close_timestamp).map_err(error)?;
                for (id, revisions) in &schedules {
                    if frozen.contains(id) {continue;}
                    let n = revisions.partition_point(|r| r.0 < cutoff);
                    if let Some((_, entry, event)) = n.checked_sub(1).and_then(|i| revisions.get(i)) {
                        if entry == &labels[e] {
                            if publication.is_some() {return Err(error("ambiguous coincident announced windows"));}
                            publication = Some(*event);
                        }
                    }
                }
                let Some(event) = publication else {continue;};
                frozen.insert(event.event_id.clone());
                let end = event.end.to_string();
                match labels.binary_search(&end) {
                    Ok(i) => Some(i),
                    Err(_) if labels.last().is_some_and(|last| last < &end) => None,
                    Err(_) => return Err(error("announced exit missing official session")),
                }
            }
            ExitAnchor::Entry => e.checked_add(xd).filter(|i| *i < labels.len()),
            ExitAnchor::MonthEnd => labels.binary_search(&month_end(cal, signal)?).ok(),
        };
        if x.is_some_and(|x| x < e || (x == e && !(ep == Phase::Open && xp == Phase::Close))) {
            return Err(error("event window exit must follow entry"));
        }
        let session = |i: usize| {
            sessions
                .get(labels[i].as_str())
                .copied()
                .ok_or_else(|| error("missing sealed auction clock"))
        };
        let auction = |i, p| -> Result<&str, EngineRuntimeError> {
            let s = session(i)?;
            Ok(if p == Phase::Open {
                &s.open_timestamp
            } else {
                &s.close_timestamp
            })
        };
        let cutoff = auction(e, ep)?;
        let decision_close = &session(d)?.close_timestamp;
        let mut inputs = Vec::new();
        let observe = |field: &str,
                       symbol: Option<&str>|
         -> Result<Observation, EngineRuntimeError> {
            let reference = refs.get(field);
            let row = dates
                .binary_search(signal)
                .map_err(|_| error("decision field lacks official market session"))?;
            let col = if let Some(s) = symbol {
                symbols
                    .iter()
                    .position(|n| n == s)
                    .ok_or_else(|| error("unknown decision asset"))?
            } else if reference.is_some() || symbols.len() == 1 {
                0
            } else {
                return Err(error("decision operand.symbol required"));
            };
            let (value, clock) = if let Some(id) = reference {
                let history = histories
                    .get(id)
                    .ok_or_else(|| error("missing sealed event window reference stream"))?;
                let Some((index, row_id, event, row_available)) = history.rows.get(signal) else {
                    return Ok(Observation {
                        value: None,
                        evidence: json!({"feature_id":id,"session":signal,"reason":"missing_source_session"}),
                    });
                };
                let values = history
                    .fields
                    .get(field)
                    .ok_or_else(|| error("unknown reference decision field"))?;
                (
                    values.as_slice().get(*index).copied(),
                    json!({"feature_id":id,"source_row_id":row_id,"source_session":signal,"observation_time_ns":event,
                        "source_available_time_ns":row_available,"available_time_ns":history.clocks.get(field).and_then(|c| c.get(*index)).copied().flatten(),"entry_cutoff":cutoff}),
                )
            } else {
                let values = fields
                    .get(field)
                    .ok_or_else(|| error("unknown event decision field"))?;
                (
                    values.as_slice().get(row * symbols.len() + col).copied(),
                    json!({"event_timestamp":decision_close,"available_time_ns":clocks.get(field).and_then(|clock| clock.get(row * symbols.len() + col)).copied().flatten(),"entry_cutoff":cutoff}),
                )
            };
            let cutoff_ns = parse_utc_nanos(cutoff).map_err(error)?;
            let close_ns = parse_utc_nanos(decision_close).map_err(error)?;
            let usable = clock["available_time_ns"].as_i64().is_some_and(|available|
                available < cutoff_ns && (rule.restore.is_none() || available <= close_ns));
            Ok(Observation {
                value: value.filter(|v| usable && v.is_finite()),
                evidence: clock,
            })
        };
        let weights = rule.target.resolve(&observe, &mut inputs)?;
        let decision_ns = inputs
            .iter()
            .filter_map(|i| i["clock"]["available_time_ns"].as_i64())
            .fold(parse_utc_nanos(decision_close).map_err(error)?, i64::max);
        let mut snapshot = json!({"decision_session":signal,"decision_time_ns":decision_ns.to_string(),
            "inputs":inputs,"target_weights":weights,"entry_session":labels[e],"entry_phase":phase_name(ep),"entry_timestamp":cutoff,
            "exit_session":x.map(|i| &labels[i]),"exit_phase":phase_name(xp),"exit_timestamp":x.map(|i|auction(i,xp)).transpose()?,
            "exit_anchor":decision.rebalance["event_window"]["exit_anchor"],"exit_offset":xd});
        if let Some(event) = publication { snapshot["announcement"] = json!(event); }
        let Some(weights) = weights else {
            snapshot["status"] = json!("insufficient_data");
            audit.push(snapshot);
            continue;
        };
        if weights.values().all(|v| v.as_f64() == Some(0.0)) {
            snapshot["status"] = json!("cash");
            audit.push(snapshot);
            continue;
        }
        if decision_ns >= parse_utc_nanos(cutoff).map_err(error)? {
            return Err(error("decision unavailable before entry"));
        }
        if last_exit.is_some_and(|i| i >= e) {
            return Err(error("overlapping event windows"));
        }
        last_exit = Some(x.unwrap_or(labels.len()));
        snapshot["status"] = json!(if x.is_some() {
            "scheduled"
        } else {
            "exit_beyond_sample"
        });
        result[e].push(cash_intent(ep, ep == Phase::Open, weights.clone(), "event_window_entry", snapshot.clone()));
        if let Some(x) = x {
            let exit_weights = if let Some(restore) = &rule.restore {
                snapshot["exit_target_weights"] = json!(restore.weights);
                restore.weights.clone()
            } else {
                symbols.iter().map(|s| (s.clone(), json!(0))).collect()
            };
            result[x].push(cash_intent(xp, xp == Phase::Open, exit_weights, "event_window_exit", snapshot.clone()));
        }
        audit.push(snapshot);
    }
    Ok(result)
}
