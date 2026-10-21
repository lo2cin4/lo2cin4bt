//! Settlement provenance and one-shot reinvestment decisions; cash is credited only by the reducer.
use super::cash_runtime_v230::CashEvidenceRow;
use crate::cash_execution_matcher::{
    DeterministicExecutionCost, EventKey, ExecutionMatcher, ExplicitOrderIntent, ReferenceQuote,
    TimeInForce,
};
use crate::cash_quantity::{cash_event_sink::CashOrderMetadata, ReducerIdentity, ScaleSpec, Side};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct SettlementReceipt {
    pub symbol: String,
    pub parent_settlement_id: String,
    pub net_credit_atoms: i64,
    pub settled_at: i64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum ReinvestmentStatus {
    Pending,
    Submitted,
    Completed,
    KeptAsCash,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct PendingReinvestment {
    #[serde(flatten)]
    pub receipt: SettlementReceipt,
    pub status: ReinvestmentStatus,
    pub order_id: Option<String>,
    pub kept_reason: Option<String>,
    pub budget_atoms: i64,
    pub actual_debit_atoms: i64,
}
#[derive(Default)]
pub(super) struct Reinvestments {
    enabled: bool,
    parents: BTreeMap<String, PendingReinvestment>,
}
impl Reinvestments {
    pub fn new(policy: Option<&Value>) -> Result<Self, String> {
        Ok(Self {
            enabled: crate::cash_quantity_contract::reinvestment_enabled(policy)?,
            parents: BTreeMap::new(),
        })
    }
    pub fn register(&mut self, receipts: Vec<SettlementReceipt>) -> Result<(), String> {
        if !self.enabled {
            return Ok(());
        }
        for receipt in receipts {
            if receipt.net_credit_atoms < 0 {
                return Err("negative settlement credit".into());
            }
            if let Some(existing) = self.parents.get(&receipt.parent_settlement_id) {
                if existing.receipt != receipt {
                    return Err("reinvestment parent conflict".into());
                }
                continue;
            }
            self.parents.insert(
                receipt.parent_settlement_id.clone(),
                PendingReinvestment {
                    receipt,
                    status: ReinvestmentStatus::Pending,
                    order_id: None,
                    kept_reason: None,
                    budget_atoms: 0,
                    actual_debit_atoms: 0,
                },
            );
        }
        Ok(())
    }
    pub fn activation_needed(&self, symbol: &str) -> bool {
        self.parents.values().any(|parent| {
            parent.receipt.symbol == symbol && parent.status == ReinvestmentStatus::Submitted
        })
    }
    pub fn ordered_symbols(&self) -> Vec<String> {
        let mut pending = self
            .parents
            .values()
            .filter(|parent| parent.status == ReinvestmentStatus::Pending)
            .collect::<Vec<_>>();
        pending.sort_by_key(|parent| {
            (
                parent.receipt.settled_at,
                parent.receipt.parent_settlement_id.clone(),
            )
        });
        pending
            .into_iter()
            .map(|parent| parent.receipt.symbol.clone())
            .collect()
    }
    pub fn decide(
        &mut self,
        symbol: &str,
        matcher: &mut ExecutionMatcher,
        positive_target: bool,
        reference: &CashEvidenceRow,
        next_open: Option<i64>,
        identity: &ReducerIdentity,
    ) -> Result<bool, String> {
        let mut keys = self
            .parents
            .iter()
            .filter(|(_, parent)| {
                parent.receipt.symbol == symbol && parent.status == ReinvestmentStatus::Pending
            })
            .map(|(key, parent)| (parent.receipt.settled_at, key.clone()))
            .collect::<Vec<_>>();
        keys.sort();
        let mut submitted = false;
        for (_, key) in keys.into_iter().take(1) {
            let parent = self
                .parents
                .get_mut(&key)
                .ok_or("reinvestment parent missing")?;
            let state = matcher
                .snapshot()
                .map_err(|error| format!("reinvestment snapshot: {error:?}"))?;
            let reason = eligibility_reason(
                positive_target,
                state.reducer.position.quantity,
                state.reserved_sell_quantity > 0,
                next_open,
            );
            if let Some(reason) = reason {
                parent.status = ReinvestmentStatus::KeptAsCash;
                parent.kept_reason = Some(reason.into());
                continue;
            }
            let available = matcher
                .available_cash_after_reservations()
                .map_err(|error| format!("reinvestment cash: {error:?}"))?
                .max(0);
            let budget = parent.receipt.net_credit_atoms.min(available);
            parent.budget_atoms = budget;
            if budget == 0 {
                parent.status = ReinvestmentStatus::KeptAsCash;
                parent.kept_reason = Some("cash_used_or_reserved_by_strategy".into());
                continue;
            }
            let quantity = matcher
                .cash_budget_quantity(reference.close_price, budget)
                .map_err(|error| format!("reinvestment sizing: {error:?}"))?;
            if quantity == 0 {
                parent.status = ReinvestmentStatus::KeptAsCash;
                parent.kept_reason = Some("below_minimum_lot".into());
                continue;
            }
            let activation = next_open.ok_or("next open missing")?;
            if !reinvestment_clock_valid(
                parent.receipt.settled_at,
                reference.available_ns,
                activation,
            ) {
                return Err("reinvestment time reversed".into());
            }
            let order_id = format!("{}::reinvestment::{}", identity.candidate_id, key);
            matcher
                .admit(ExplicitOrderIntent {
                    cash_budget_limit_atoms: Some(budget),
                    order_metadata: Some(CashOrderMetadata {
                        order_source: "simulated_dividend_reinvestment".into(),
                        symbol: symbol.into(),
                        parent_settlement_id: key.clone(),
                        net_credit_atoms: parent.receipt.net_credit_atoms,
                        cash_budget_limit_atoms: budget,
                        reference_source_row_id: reference.source_row_id.clone(),
                        reference_available_at: reference.available_ns,
                        submitted_at: reference.available_ns,
                        activation_at: activation,
                        held_quantity_atoms: state.reducer.position.quantity,
                        desired_target_positive: positive_target,
                        pending_sell: false,
                    }),
                    event_id: format!("{order_id}::submit"),
                    order_id: order_id.clone(),
                    side: Side::Buy,
                    quantity,
                    submitted_at: EventKey {
                        effective_time: reference.available_ns,
                        sequence: reference.sequence,
                    },
                    activation: EventKey {
                        effective_time: activation,
                        sequence: 0,
                    },
                    reference: ReferenceQuote {
                        price: reference.close_price,
                        available_at: EventKey {
                            effective_time: reference.available_ns,
                            sequence: reference.sequence,
                        },
                        identity: identity.clone(),
                    },
                    time_in_force: TimeInForce::IocMarket,
                })
                .map_err(|error| format!("reinvestment admit: {error:?}"))?;
            parent.status = ReinvestmentStatus::Submitted;
            parent.order_id = Some(order_id);
            submitted = true;
        }
        Ok(submitted)
    }
    pub fn record_fills(
        &mut self,
        outcome: &crate::cash_execution_matcher::ActivationOutcome,
        scales: &ScaleSpec,
        cost: &DeterministicExecutionCost,
    ) -> Result<(), String> {
        for fill in &outcome.fills {
            if let Some(parent) = self
                .parents
                .values_mut()
                .find(|parent| parent.order_id.as_deref() == Some(&fill.order_id))
            {
                let gross = crate::cash_quantity::price_quantity_to_money(
                    fill.price,
                    fill.quantity,
                    scales,
                )
                .map_err(|error| format!("reinvestment gross: {error:?}"))?;
                let fee = crate::cash_execution_matcher::fill_fee(
                    fill.price,
                    fill.quantity,
                    scales,
                    &cost.fee,
                )
                .map_err(|error| format!("reinvestment fee: {error:?}"))?;
                parent.actual_debit_atoms = parent
                    .actual_debit_atoms
                    .checked_add(gross)
                    .and_then(|debit| debit.checked_add(fee))
                    .ok_or("reinvestment debit overflow")?;
                if parent.actual_debit_atoms > parent.budget_atoms {
                    return Err("reinvestment debit exceeds budget".into());
                }
            }
        }
        for parent in self.parents.values_mut() {
            if outcome
                .fills
                .iter()
                .any(|fill| parent.order_id.as_deref() == Some(&fill.order_id))
                || outcome
                    .cancellations
                    .iter()
                    .any(|cancel| parent.order_id.as_deref() == Some(&cancel.order_id))
            {
                parent.status = ReinvestmentStatus::Completed;
                if let Some(cancel) = outcome
                    .cancellations
                    .iter()
                    .find(|cancel| parent.order_id.as_deref() == Some(&cancel.order_id))
                {
                    parent.kept_reason = Some(cancel.reason.clone());
                }
            }
        }
        Ok(())
    }
    pub fn summary(&self) -> Value {
        json!({"schema_version":"dividend_reinvestment_summary.v1","mode":if self.enabled {"simulated_same_asset"} else {"none"},"tax":"not_modeled", "reinvested_order_count":self.parents.values().filter(|parent|parent.actual_debit_atoms>0).count(),"submitted_order_count":self.parents.values().filter(|parent|parent.order_id.is_some()).count(),"actual_debit_atoms":self.parents.values().map(|parent|parent.actual_debit_atoms as i128).sum::<i128>().to_string(),"parents":self.parents.values().collect::<Vec<_>>()})
    }
}

fn reinvestment_clock_valid(
    settled_at: i64,
    reference_available_at: i64,
    activation_at: i64,
) -> bool {
    settled_at <= reference_available_at && reference_available_at < activation_at
}

fn eligibility_reason(
    positive: bool,
    held: i64,
    pending_sell: bool,
    next_open: Option<i64>,
) -> Option<&'static str> {
    if !positive {
        Some("nonpositive_target")
    } else if held <= 0 {
        Some("already_exit")
    } else if pending_sell {
        Some("pending_sell")
    } else if next_open.is_none() {
        Some("no_next_legal_bar")
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cash_execution_matcher::{
        DeterministicFeeModel, DeterministicSlippageModel, MatchingEvent, PriorCompletedCapacity,
    };
    use crate::cash_quantity::ReducerConfig;
    fn fixture(symbol: &str) -> (ReducerConfig, DeterministicExecutionCost) {
        (
            ReducerConfig {
                scales: ScaleSpec {
                    money_scale: 2,
                    price_scale: 2,
                    quantity_scale: 0,
                    money_increment: 1,
                    price_increment: 1,
                    quantity_increment: 1,
                },
                initial_cash: 10000,
                identity: ReducerIdentity {
                    execution_id: "e".into(),
                    candidate_id: "c".into(),
                    account_id: "a".into(),
                    strategy_id: "s".into(),
                    base_currency: "USD".into(),
                    instrument: symbol.into(),
                },
            },
            DeterministicExecutionCost {
                fee: DeterministicFeeModel {
                    fixed_fee: 10,
                    notional_bps: 0,
                },
                slippage: DeterministicSlippageModel { bps: 0 },
                max_fills_per_order: 1,
            },
        )
    }
    fn intent(
        config: &ReducerConfig,
        id: &str,
        budget: Option<i64>,
        quantity: i64,
    ) -> ExplicitOrderIntent {
        ExplicitOrderIntent {
            cash_budget_limit_atoms: budget,
            order_metadata: None,
            event_id: format!("{id}-submit"),
            order_id: id.into(),
            side: Side::Buy,
            quantity,
            submitted_at: EventKey {
                effective_time: 2,
                sequence: 1,
            },
            activation: EventKey {
                effective_time: 3,
                sequence: 0,
            },
            reference: ReferenceQuote {
                price: 1000,
                available_at: EventKey {
                    effective_time: 1,
                    sequence: 0,
                },
                identity: config.identity.clone(),
            },
            time_in_force: TimeInForce::IocMarket,
        }
    }
    fn event(config: &ReducerConfig, price: i64) -> MatchingEvent {
        MatchingEvent {
            event_id: "fill".into(),
            key: EventKey {
                effective_time: 3,
                sequence: 4,
            },
            raw_price: price,
            capacity: Some(PriorCompletedCapacity {
                quantity: 100,
                completed_at: EventKey {
                    effective_time: 1,
                    sequence: 0,
                },
                source_id: "prior".into(),
                identity: config.identity.clone(),
            }),
            identity: config.identity.clone(),
        }
    }
    #[test]
    fn dividend_pipeline_budget_parent_timing_none_exit_shared_reserve() {
        let (config, cost) = fixture("A");
        let mut exact = ExecutionMatcher::new_with_cost(config.clone(), cost.clone()).unwrap();
        assert_eq!(exact.cash_budget_quantity(1000, 1000).unwrap(), 0);
        assert_eq!(exact.cash_budget_quantity(1000, 1010).unwrap(), 1);
        exact
            .admit(intent(&config, "exact", Some(1010), 1))
            .unwrap();
        let fill = exact
            .activate_next_bar_open_proxy(event(&config, 1000))
            .unwrap();
        assert_eq!(fill.fills[0].quantity, 1);
        assert_eq!(exact.snapshot().unwrap().reducer.cash, 8990);
        // Red control: the original unbounded order can spend other account cash on a gap.
        let mut control = ExecutionMatcher::new_with_cost(config.clone(), cost.clone()).unwrap();
        control.admit(intent(&config, "control", None, 1)).unwrap();
        control
            .activate_next_bar_open_proxy(event(&config, 1100))
            .unwrap();
        assert_eq!(control.snapshot().unwrap().reducer.cash, 8890);
        let mut bounded = ExecutionMatcher::new_with_cost(config.clone(), cost.clone()).unwrap();
        bounded
            .admit(intent(&config, "gap", Some(1010), 1))
            .unwrap();
        let outcome = bounded
            .activate_next_bar_open_proxy(event(&config, 1100))
            .unwrap();
        assert!(outcome.fills.is_empty());
        assert_eq!(bounded.snapshot().unwrap().reducer.cash, 10000);
        let receipt = SettlementReceipt {
            symbol: "A".into(),
            parent_settlement_id: "parent".into(),
            net_credit_atoms: 1010,
            settled_at: 1,
        };
        let mut none = Reinvestments::new(None).unwrap();
        none.register(vec![receipt.clone()]).unwrap();
        assert!(none.parents.is_empty());
        assert_eq!(
            eligibility_reason(true, 0, false, Some(3)),
            Some("already_exit")
        );
        assert!(reinvestment_clock_valid(1, 2, 3));
        assert!(!reinvestment_clock_valid(3, 2, 3) && !reinvestment_clock_valid(1, 3, 3));
        let mut pending=Reinvestments::new(Some(&json!({"schema_version":"dividend_reinvestment_policy.v1","mode":"simulated_same_asset"}))).unwrap();
        pending.register(vec![receipt.clone(), receipt]).unwrap();
        assert_eq!(pending.parents.len(), 1);
        let parent = pending.parents.get_mut("parent").unwrap();
        parent.order_id = Some("gap".into());
        parent.status = ReinvestmentStatus::Submitted;
        parent.budget_atoms = 1010;
        pending
            .record_fills(&outcome, &config.scales, &cost)
            .unwrap();
        assert_eq!(pending.summary()["reinvested_order_count"], 0);
        assert!(pending.parents["parent"].kept_reason.is_some());
        let wallet =
            crate::cash_wallet::CashWallet::new(config.initial_cash, "USD".into(), &config.scales)
                .unwrap();
        let mut a = ExecutionMatcher::new_with_cost(config.clone(), cost.clone()).unwrap();
        let (b_config, _) = fixture("B");
        let mut b = ExecutionMatcher::new_with_cost(b_config, cost).unwrap();
        a.attach_shared_account(wallet.clone(), None).unwrap();
        b.attach_shared_account(wallet, None).unwrap();
        a.admit(intent(&config, "reserve", None, 9)).unwrap();
        assert_eq!(b.cash_budget_quantity(1000, 1010).unwrap(), 0);
    }
}
