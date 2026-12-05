use super::cash_runtime_v230::{capability_scales, cash_row_matches_source_bar, CashEvidenceRow};
use super::*;
use crate::cash_execution_matcher::{EventKey, ExecutionMatcher};
#[derive(Clone)]
pub(super) struct StockSettlement {
    source_row_id: String,
    parent_action_id: String,
    due_calendar_date: String,
    delay_calendar_days: u32,
}
pub(super) fn build_stock_settlement_schedule(
    rows: &BTreeMap<String, crate::market_data_kernel::StockBasisRow>,
    policy: Option<&Value>,
) -> Result<BTreeMap<String, Vec<StockSettlement>>, EngineRuntimeError> {
    if rows.is_empty() {
        return Ok(BTreeMap::new());
    }
    let policy = policy.ok_or_else(|| {
        EngineRuntimeError::InvalidRequest("stock cash dividend settlement policy missing".into())
    })?;
    let days = match crate::cash_quantity_contract::parse_dividend_settlement_policy(policy)
        .map_err(|e| EngineRuntimeError::InvalidRequest(e.to_string()))?
    {
        crate::cash_quantity_contract::DividendSettlementPolicy::ReceivableOnly => {
            return Ok(BTreeMap::new())
        }
        crate::cash_quantity_contract::DividendSettlementPolicy::SimulatedAfterExDate(days) => days,
    };
    let sessions = rows
        .values()
        .filter(|row| row.scope == "execution_parent")
        .map(|row| row.session_label.clone())
        .collect();
    let mut schedule: BTreeMap<String, Vec<StockSettlement>> = BTreeMap::new();
    for source in rows
        .values()
        .filter(|row| row.scope == "execution_parent" && row.dividends.is_some_and(|v| v > 0.0))
    {
        if let Some((due, session)) = crate::market_data_kernel::first_dividend_settlement_session(
            &source.session_label,
            days,
            &sessions,
        )
        .map_err(EngineRuntimeError::InvalidBundle)?
        {
            schedule.entry(session).or_default().push(StockSettlement {
                source_row_id: source.source_row_id.clone(),
                parent_action_id: format!("{}::dividend_exdate", source.source_row_id),
                due_calendar_date: due,
                delay_calendar_days: days,
            });
        }
    }
    Ok(schedule)
}
#[expect(clippy::too_many_arguments, reason = "Keep pricing evidence, source identity and eligibility cutoffs explicit at this boundary")]
pub(super) fn apply_stock_actions(
    matcher: &mut ExecutionMatcher,
    rows: &BTreeMap<String, crate::market_data_kernel::StockBasisRow>,
    schedule: &BTreeMap<String, Vec<StockSettlement>>,
    applied: &mut std::collections::BTreeSet<String>,
    evidence: &CashEvidenceRow,
    bars: &[super::SourceBar],
    capability: &Value,
    settlement_policy: Option<&Value>,
) -> Result<Vec<super::cash_reinvestment::SettlementReceipt>, EngineRuntimeError> {
    let mut receipts = Vec::new();
    if rows.is_empty() {
        return Ok(receipts);
    }
    let scales = capability_scales(capability)?;
    let open_time = || -> Result<i64, EngineRuntimeError> {
        parse_utc_nanos(
            &bars
                .iter()
                .find(|bar| cash_row_matches_source_bar(evidence, bar))
                .ok_or_else(|| {
                    EngineRuntimeError::InvalidBundle("stock action clock missing".into())
                })?
                .bar_open_timestamp,
        )
        .map_err(|e| EngineRuntimeError::InvalidBundle(e.to_string()))
    };
    let source = rows
        .get(&evidence.source_row_id)
        .ok_or_else(|| EngineRuntimeError::InvalidBundle("stock source missing".into()))?;
    let policy = crate::cash_quantity_contract::parse_corporate_action_policy(capability)
        .map_err(|e| EngineRuntimeError::InvalidRequest(e.to_string()))?;
    if source.stock_splits.is_some_and(|v| v != 0.0)
        && !applied.contains(&format!("{}::split", source.source_row_id))
    {
        if source.dividends.is_some_and(|v| v > 0.0) {
            return Err(EngineRuntimeError::InvalidBundle(
                "action_ordering_unresolved".into(),
            ));
        }
        if policy.splits != crate::cash_quantity_contract::SplitMode::SourceRequired
            || (source.source_basis != "raw_tradable" && !crate::market_data_kernel::stock_share_units::restores(&capability["stock_price_basis_policy"]))
        {
            return Err(EngineRuntimeError::InvalidBundle(
                "execution_basis_unresolved".into(),
            ));
        }
        let action_id = format!("{}::split", source.source_row_id);
        let snapshot = matcher
            .snapshot()
            .map_err(|e| EngineRuntimeError::Accounting(format!("stock split snapshot: {e:?}")))?;
        let mut action = stock_split_payload(
            source,
            &snapshot.reducer,
            scales.money_scale,
            settlement_policy,
        )?;
        if capability["corporate_actions"]["schema_version"]=="corporate_action_policy.v3" {
            action.simulation_resolution=Some(crate::cash_quantity::cash_event_sink::SimulatedSplitCashInLieuV1 {
                policy: "simulated_cash_in_lieu_at_effective_open".into(),price_atoms:evidence.open_price,
                price_scale:scales.price_scale,source_row_id:source.source_row_id.clone(),
            });
        }
        matcher
            .apply_stock_action(
                &action_id,
                &EventKey {
                    effective_time: open_time()?,
                    sequence: evidence.sequence,
                },
                action,
            )
            .map_err(|e| EngineRuntimeError::Accounting(format!("stock split: {e:?}")))?;
        applied.insert(action_id);
    }
    if policy.dividends == crate::cash_quantity_contract::DividendMode::SourceRequired
        && source.dividends.is_some_and(|v| v > 0.0)
        && !applied.contains(&source.source_row_id)
    {
        let snapshot = matcher
            .snapshot()
            .map_err(|e| EngineRuntimeError::Accounting(format!("stock entitlement: {e:?}")))?;
        // A purchase at this ex-date open must never create prior-close entitlement.
        if snapshot.reducer.position.quantity > 0 {
            let amount = crate::perpetual_account_data::decimal_to_atoms(
                &source
                    .dividends
                    .ok_or_else(|| {
                        EngineRuntimeError::InvalidBundle("dividend coverage missing".into())
                    })?
                    .to_string(),
                scales.money_scale,
                true,
            )
            .map_err(|e| {
                EngineRuntimeError::InvalidBundle(format!("stock dividend precision: {e}"))
            })?;
            let action_id = format!("{}::dividend_exdate", source.source_row_id);
            let action = crate::cash_quantity::cash_event_sink::CorporateActionPayloadV1 { simulation_resolution: None,
                corporate_action_knowledge: Some("assumed_at_effective_open".into()),
                settlement_policy: settlement_policy.cloned(),
                source_action_id: action_id.clone(),
                source_row_id: source.source_row_id.clone(),
                kind: "dividend_receivable".into(),
                per_share_money_atoms: Some(amount.to_string()),
                split_numerator: 1,
                split_denominator: 1,
                eligible_quantity_atoms: snapshot.reducer.position.quantity.to_string(),
                per_share_money_scale: scales.money_scale,
                parent_action_id: None,
                simulated_settlement: None,
                settlement_money_atoms: None,
            };
            matcher
                .apply_stock_action(
                    &action_id,
                    &EventKey {
                        effective_time: open_time()?,
                        sequence: evidence.sequence,
                    },
                    action,
                )
                .map_err(|e| {
                    EngineRuntimeError::Accounting(format!("stock ex-date receivable: {e:?}"))
                })?;
            applied.insert(format!("{}::recognized", source.source_row_id));
        }
        applied.insert(source.source_row_id.clone());
    }
    if let Some(due) = schedule.get(&evidence.session_label) {
        for settlement in due {
            let recognized = format!("{}::recognized", settlement.source_row_id);
            let action_id = format!(
                "{}::dividend_simulated_settlement",
                settlement.source_row_id
            );
            if !applied.contains(&recognized) || applied.contains(&action_id) {
                continue;
            }
            let time = open_time()?;
            let action = crate::cash_quantity::cash_event_sink::CorporateActionPayloadV1 { simulation_resolution: None,
                corporate_action_knowledge: Some("assumed_at_effective_open".into()),
                settlement_policy: settlement_policy.cloned(),
                source_action_id: action_id.clone(),
                source_row_id: settlement.source_row_id.clone(),
                kind: "dividend_simulated_settlement".into(),
                per_share_money_atoms: None,
                split_numerator: 1,
                split_denominator: 1,
                eligible_quantity_atoms: "0".into(),
                per_share_money_scale: scales.money_scale,
                parent_action_id: Some(settlement.parent_action_id.clone()),
                settlement_money_atoms: None,
                simulated_settlement: Some(
                    crate::cash_quantity::cash_event_sink::SimulatedDividendSettlementV1 {
                        schema_version: "simulated_dividend_settlement.v1".into(),
                        delay_calendar_days: settlement.delay_calendar_days,
                        due_calendar_date: settlement.due_calendar_date.clone(),
                        effective_session_label: evidence.session_label.clone(),
                        effective_time_ns: time,
                        settlement_source: "simulation_policy_not_provider_payment".into(),
                    },
                ),
            };
            let before = matcher.snapshot().map_err(|error|EngineRuntimeError::Accounting(format!("settlement snapshot: {error:?}")))?.reducer.cash;
            matcher
                .apply_stock_action(
                    &action_id,
                    &EventKey {
                        effective_time: time,
                        sequence: evidence.sequence,
                    },
                    action,
                )
                .map_err(|e| {
                    EngineRuntimeError::Accounting(format!("simulated dividend settlement: {e:?}"))
                })?;
            let after = matcher.snapshot().map_err(|error|EngineRuntimeError::Accounting(format!("settlement snapshot: {error:?}")))?.reducer.cash;
            let credit = after.checked_sub(before).ok_or_else(||EngineRuntimeError::Accounting("settlement credit overflow".into()))?;
            receipts.push(super::cash_reinvestment::SettlementReceipt { symbol: source.symbol.clone(), parent_settlement_id: action_id.clone(), net_credit_atoms: credit, settled_at: time });
            applied.insert(action_id);
        }
    }
    Ok(receipts)
}

pub(crate) fn split_ratio(value: f64) -> Result<(i64, i64), EngineRuntimeError> {
    let text = value.to_string();
    let (whole, fraction) = text.split_once('.').unwrap_or((&text, ""));
    let denominator = 10i64
        .checked_pow(fraction.len() as u32)
        .ok_or_else(|| EngineRuntimeError::InvalidBundle("split ratio overflow".into()))?;
    let numerator = whole
        .parse::<i64>()
        .ok()
        .and_then(|n| n.checked_mul(denominator))
        .and_then(|n| {
            fraction
                .parse::<i64>()
                .ok()
                .or(Some(0))
                .and_then(|f| n.checked_add(f))
        })
        .filter(|n| *n > 0)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidBundle("invalid positive decimal split ratio".into())
        })?;
    let (mut a, mut b) = (numerator, denominator);
    while b != 0 {
        let next = a % b;
        a = b;
        b = next;
    }
    Ok((numerator / a, denominator / a))
}

pub(super) fn validate_stock_action_sources(
    rows: &BTreeMap<String, crate::market_data_kernel::StockBasisRow>,
    capability: &Value,
) -> Result<(), EngineRuntimeError> {
    use crate::cash_quantity_contract::{DividendMode, SplitMode};
    let policy = crate::cash_quantity_contract::parse_corporate_action_policy(capability)
        .map_err(|e| EngineRuntimeError::InvalidRequest(e.to_string()))?;
    let stock = capability.get("stock_price_basis_policy");
    if stock.is_some()
        || matches!(capability["corporate_actions"]["schema_version"].as_str(),Some("corporate_action_policy.v2"|"corporate_action_policy.v3"))
    {
        if rows.is_empty() {
            return Err(EngineRuntimeError::InvalidBundle(
                "stock source coverage unavailable".into(),
            ));
        }
        for row in rows.values() {
            let split = row.stock_splits.ok_or_else(|| {
                EngineRuntimeError::InvalidBundle("split source coverage unavailable".into())
            })?;
            if policy.dividends == DividendMode::SourceRequired && row.dividends.is_none() {
                return Err(EngineRuntimeError::InvalidBundle(
                    "dividend source coverage unavailable".into(),
                ));
            }
            if split != 0.0 && row.source_basis == "provider_split_adjusted"
                && stock.is_none_or(|policy| !crate::market_data_kernel::stock_share_units::restores(policy)) {
                return Err(EngineRuntimeError::InvalidBundle("execution_basis_unresolved: zero-only stock policy has nonzero split".into()));
            }
            if policy.splits == SplitMode::VerifiedNone && split != 0.0 {
                return Err(EngineRuntimeError::InvalidBundle(
                    "split_verified_none_contradicted".into(),
                ));
            }
            if split != 0.0 && row.dividends.is_some_and(|v| v > 0.0) {
                return Err(EngineRuntimeError::InvalidBundle(
                    "action_ordering_unresolved".into(),
                ));
            }
            if stock.is_some_and(|p| p["provider_quote_basis"] != row.source_basis) {
                return Err(EngineRuntimeError::InvalidBundle(
                    "source quote basis differs from declared basis".into(),
                ));
            }
            if stock.is_some_and(|p| p["decision_basis"] != "raw") && row.adj_close.is_none() {
                return Err(EngineRuntimeError::InvalidBundle(
                    "adjusted decision requires AdjClose".into(),
                ));
            }
        }
    }
    Ok(())
}
#[cfg(test)]
mod dividend_pipeline_helper_tests {
    use super::*;
    use serde_json::json;
    fn rows() -> BTreeMap<String, crate::market_data_kernel::StockBasisRow> {
        BTreeMap::from([(
            "row".into(),
            crate::market_data_kernel::StockBasisRow {
                source_row_id: "row".into(),
                symbol: "unit".into(),
                session_label: "2024-01-02".into(),
                scope: "execution_parent".into(),
                quote_open: 100.0,
                quote_high: 100.0,
                quote_low: 100.0,
                quote_close: 100.0,
                quote_volume: 1.0,
                adj_close: None,
                dividends: None,
                stock_splits: Some(0.0),
                source_basis: "raw_tradable".into(),
                basis_asof: "2024-01-02".into(),
            },
        )])
    }
    #[test]
    fn dividend_pipeline_independent_coverage_and_receivable_only() {
        let mut rows = rows();
        let mut cap = json!({"stock_price_basis_policy":{"decision_basis":"raw","provider_quote_basis":"raw_tradable"},"corporate_actions":{"schema_version":"corporate_action_policy.v2","event_clock_policy":"ex_date_open_assumed","dividends":{"mode":"not_modeled"},"splits":{"mode":"verified_none","source":"same_provider"}}});
        validate_stock_action_sources(&rows, &cap).unwrap();
        cap["stock_price_basis_policy"]["decision_basis"] =
            json!("provider_split_dividend_adjusted");
        assert!(validate_stock_action_sources(&rows, &cap).is_err());
        cap["stock_price_basis_policy"]["decision_basis"] = json!("raw");
        cap["corporate_actions"]["dividends"] =
            json!({"mode":"source_required","source":"same_provider"});
        assert!(validate_stock_action_sources(&rows, &cap).is_err());
        rows.get_mut("row").unwrap().dividends = Some(0.5);
        validate_stock_action_sources(&rows, &cap).unwrap();
        assert!(build_stock_settlement_schedule(
            &rows,
            Some(
                &json!({"schema_version":"dividend_settlement_policy.v2","kind":"receivable_only"})
            )
        )
        .unwrap()
        .is_empty());
        rows.get_mut("row").unwrap().stock_splits = Some(2.0);
        assert!(validate_stock_action_sources(&rows, &cap).is_err());
        assert_eq!(split_ratio(1.5).unwrap(), (3, 2));
        assert_eq!(split_ratio(2.0).unwrap(), (2, 1));
    }
}

fn stock_split_payload(
    source: &crate::market_data_kernel::StockBasisRow,
    snapshot: &crate::cash_quantity::ReducerSnapshot,
    money_scale: u32,
    settlement_policy: Option<&Value>,
) -> Result<crate::cash_quantity::cash_event_sink::CorporateActionPayloadV1, EngineRuntimeError> {
    let (numerator, denominator) = split_ratio(
        source
            .stock_splits
            .ok_or_else(|| EngineRuntimeError::InvalidBundle("split source missing".into()))?,
    )?;
    Ok(
        crate::cash_quantity::cash_event_sink::CorporateActionPayloadV1 { simulation_resolution: None,
            corporate_action_knowledge: Some("assumed_at_effective_open".into()),
            settlement_policy: settlement_policy.cloned(),
            source_action_id: format!("{}::split", source.source_row_id),
            source_row_id: source.source_row_id.clone(),
            kind: "split".into(),
            per_share_money_atoms: None,
            split_numerator: numerator,
            split_denominator: denominator,
            eligible_quantity_atoms: snapshot.position.quantity.to_string(),
            per_share_money_scale: money_scale,
            parent_action_id: None,
            simulated_settlement: None,
            settlement_money_atoms: None,
        },
    )
}

#[cfg(test)]
mod dividend_pipeline_raw_split_helper_test {
    use super::*;
    use crate::cash_quantity::{
        CashQuantityReducer, EventEnvelope, ReducerConfig, ReducerEvent, ReducerIdentity,
        ScaleSpec, Side,
    };
    #[test]
    fn dividend_pipeline_raw_split_no_dividend_helper_entitlement() {
        let identity = ReducerIdentity {
            execution_id: "unit".into(),
            candidate_id: "unit".into(),
            account_id: "unit".into(),
            strategy_id: "unit".into(),
            base_currency: "USD".into(),
            instrument: "unit".into(),
        };
        let scales = ScaleSpec {
            money_scale: 2,
            price_scale: 2,
            quantity_scale: 0,
            money_increment: 1,
            price_increment: 1,
            quantity_increment: 1,
        };
        let mut reducer = CashQuantityReducer::new(ReducerConfig {
            scales,
            initial_cash: 30000,
            identity: identity.clone(),
        })
        .unwrap();
        let envelope = |id: &str, time: i64| EventEnvelope {
            event_id: id.into(),
            effective_time: time,
            sequence: time as u64,
            identity: identity.clone(),
        };
        reducer
            .apply(ReducerEvent::AcceptedOrder { cash_budget_limit_atoms: None, order_metadata: None,
                envelope: envelope("buy", 1),
                order_id: "buy".into(),
                side: Side::Buy,
                requested_quantity: 2,
            })
            .unwrap();
        reducer
            .apply(ReducerEvent::Fill {
                envelope: envelope("fill", 2),
                order_id: "buy".into(),
                fill_id: "fill".into(),
                quantity: 2,
                price: 10000,
                fee: 0,
            })
            .unwrap();
        reducer
            .apply(ReducerEvent::Mark {
                envelope: envelope("mark", 3),
                price: Some(10000),
            })
            .unwrap();
        let source = crate::market_data_kernel::StockBasisRow {
            source_row_id: "split-row".into(),
            symbol: "unit".into(),
            session_label: "2024-01-02".into(),
            scope: "execution_parent".into(),
            quote_open: 50.0,
            quote_high: 50.0,
            quote_low: 50.0,
            quote_close: 50.0,
            quote_volume: 1.0,
            adj_close: None,
            dividends: None,
            stock_splits: Some(2.0),
            source_basis: "raw_tradable".into(),
            basis_asof: "2024-01-02".into(),
        };
        let cap = serde_json::json!({"stock_price_basis_policy":{"decision_basis":"raw","provider_quote_basis":"raw_tradable"},"corporate_actions":{"schema_version":"corporate_action_policy.v2","event_clock_policy":"ex_date_open_assumed","dividends":{"mode":"not_modeled"},"splits":{"mode":"source_required","source":"same_provider"}}});
        validate_stock_action_sources(
            &BTreeMap::from([(source.source_row_id.clone(), source.clone())]),
            &cap,
        )
        .unwrap();
        let action = stock_split_payload(&source, &reducer.snapshot(), 2, None).unwrap();
        assert_eq!(action.eligible_quantity_atoms, "2");
        let event = ReducerEvent::CorporateAction {
            envelope: envelope("split", 4),
            action: action.clone(),
        };
        reducer.apply(event).unwrap();
        assert_eq!(reducer.snapshot().position.quantity, 4);
        assert_eq!(reducer.snapshot().position.gross_basis, 20000);
        assert_eq!(reducer.snapshot().corporate_action_receivable_atoms, 0);
        assert_eq!(
            reducer
                .apply(ReducerEvent::CorporateAction {
                    envelope: envelope("same-source-redelivery", 5),
                    action: action.clone()
                })
                .unwrap(),
            crate::cash_quantity::ApplyOutcome::DuplicateNoop
        );
        let mut changed = action;
        changed.split_numerator = 3;
        assert!(reducer
            .apply(ReducerEvent::CorporateAction {
                envelope: envelope("source-conflict", 5),
                action: changed
            })
            .is_err());
        assert_eq!(reducer.snapshot().position.quantity, 4);
    }
}
