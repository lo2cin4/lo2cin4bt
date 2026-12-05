//! The trading clock and exact target shared by the cash and perpetual binders.
use crate::cash_execution_matcher::{EventKey, ExactWeight, ReferenceQuote, TargetWeightIntent, TimeInForce};
use crate::cash_quantity::{Atom, ReducerIdentity, ScaleSpec};
use serde_json::Value;
use std::collections::BTreeMap;

/// Strategy output before a sealed execution clock and an account bind it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UnifiedTargetIntent<S, W> {
    pub phase: ExecutionPhase,
    pub schedule: S,
    pub weights: W,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ExecutionPhase {
    Open,
    Close,
}

pub(crate) trait TargetAllocation {
    fn weight(&self, instrument: &str) -> Result<ExactWeight, &'static str>;
}

impl TargetAllocation for ExactWeight {
    fn weight(&self, _instrument: &str) -> Result<ExactWeight, &'static str> {
        Ok(self.clone())
    }
}

impl TargetAllocation for BTreeMap<String, Value> {
    fn weight(&self, instrument: &str) -> Result<ExactWeight, &'static str> {
        self.get(instrument).map(ExactWeight::from_json).unwrap_or_else(|| {
            Ok(ExactWeight { numerator: 0, denominator: 1 })
        })
    }
}

impl<S, W: TargetAllocation> UnifiedTargetIntent<S, W> {
    pub(crate) fn compile(&self, binding: &IntentBinding<'_>) -> Result<ExactWeight, &'static str> {
        binding.validate_phase(self.phase)?;
        let weight = self.weights.weight(binding.instrument.instrument)?;
        binding.validate(&Target::Weight(weight.clone()))?;
        Ok(weight)
    }
}

impl<S> UnifiedTargetIntent<S, ExactWeight> {
    /// Construct the same matcher instruction for cash and perpetual single-asset weights.
    pub(crate) fn compile_order(
        &self, binding: &IntentBinding<'_>, intent_id: String, submitted_at: EventKey,
        activation: EventKey, reference: ReferenceQuote,
    ) -> Result<TargetWeightIntent, &'static str> {
        if binding.execution.cutoff() != activation.effective_time
            || binding.instrument.instrument != reference.identity.instrument
            || binding.instrument.currency != reference.identity.base_currency
            || binding.strategy != reference.identity.strategy_id
            || binding.account.wallet != reference.identity.account_id
        {
            return Err("target order identity or execution clock differs");
        }
        Ok(TargetWeightIntent {
            intent_id,
            target: self.compile(binding)?,
            submitted_at,
            activation,
            reference,
            time_in_force: TimeInForce::IocMarket,
        })
    }
}

impl<S> UnifiedTargetIntent<S, Atom> {
    pub(crate) fn compile_quantity(&self, binding: &IntentBinding<'_>) -> Result<Atom, &'static str> {
        binding.validate_phase(self.phase)?;
        binding.validate(&Target::Quantity(self.weights))?;
        Ok(self.weights)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExecutionAt {
    Open(i64),
    Close(i64),
    ClosingMarkProxy(i64),
    Instant(i64),
}
impl ExecutionAt {
    fn cutoff(self) -> i64 {
        match self {
            Self::Open(ns) | Self::Close(ns) | Self::ClosingMarkProxy(ns) | Self::Instant(ns) => ns,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum DecisionClock {
    PreScheduled,
    Observed { source_ns: i64, available_ns: i64 },
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Target {
    Weight(ExactWeight),
    Quantity(Atom),
}

#[derive(Debug)]
pub(crate) struct InstrumentSpec<'a> {
    pub instrument: &'a str,
    pub currency: &'a str,
    pub scales: &'a ScaleSpec,
}
#[derive(Debug)]
pub(crate) struct AccountRules<'a> {
    pub wallet: &'a str,
    pub simultaneous_bar_proxy: bool,
}

#[derive(Debug)]
pub(crate) struct IntentBinding<'a> {
    pub strategy: &'a str,
    pub instrument: InstrumentSpec<'a>,
    pub account: AccountRules<'a>,
    pub lot_id: Option<&'a str>,
    pub group_id: Option<&'a str>,
    pub clock: DecisionClock,
    pub execution: ExecutionAt,
    pub expires: Option<ExecutionAt>,
}

impl<'a> IntentBinding<'a> {
    pub(crate) fn new(
        identity: &'a ReducerIdentity, scales: &'a ScaleSpec, clock: DecisionClock,
        execution: ExecutionAt, simultaneous_bar_proxy: bool,
    ) -> Self {
        Self {
            strategy: &identity.strategy_id,
            instrument: InstrumentSpec {
                instrument: &identity.instrument,
                currency: &identity.base_currency,
                scales,
            },
            account: AccountRules { wallet: &identity.account_id, simultaneous_bar_proxy },
            lot_id: None,
            group_id: None,
            clock,
            execution,
            expires: None,
        }
    }

    fn validate_phase(&self, phase: ExecutionPhase) -> Result<(), &'static str> {
        match (phase, self.execution) {
            (ExecutionPhase::Open, ExecutionAt::Open(_))
            | (ExecutionPhase::Close, ExecutionAt::Close(_) | ExecutionAt::ClosingMarkProxy(_)) => Ok(()),
            _ => Err("target phase differs from sealed execution phase"),
        }
    }

    /// The caller can enable equality only with evidence of a W2-D same-stream
    /// directly adjacent completed bar. Equality is never inferred here.
    pub(crate) fn validate(&self, target: &Target) -> Result<(), &'static str> {
        if self.strategy.is_empty()
            || self.instrument.instrument.is_empty()
            || self.instrument.currency.is_empty()
            || self.account.wallet.is_empty()
            || self.lot_id.is_some_and(str::is_empty)
            || self.group_id.is_some_and(str::is_empty)
        {
            return Err("invalid intent identity");
        }
        self.instrument
            .scales
            .validate()
            .map_err(|_| "invalid intent scale")?;
        if let DecisionClock::Observed { source_ns, available_ns } = self.clock {
            validate_clock(source_ns, available_ns, self.execution, self.account.simultaneous_bar_proxy)?;
        }
        if self.expires.is_some_and(|value| value.cutoff() <= self.execution.cutoff()) {
            return Err("ineligible intent expiry");
        }
        match target {
            Target::Weight(weight) if weight.denominator <= 0 => Err("invalid intent weight"),
            Target::Quantity(quantity)
                if quantity % self.instrument.scales.quantity_increment != 0 =>
            {
                Err("invalid intent quantity grid")
            }
            _ => Ok(()),
        }
    }


}

pub(crate) fn validate_clock(source_ns: i64, decision_ns: i64, execution: ExecutionAt, allow_proxy: bool)
    -> Result<(), &'static str>
{
    let cutoff = execution.cutoff();
    if source_ns > decision_ns {
        return Err("intent published before source observation");
    }
    if decision_ns < cutoff || (source_ns == cutoff && decision_ns == cutoff
        && ((matches!(execution, ExecutionAt::Open(_)) && allow_proxy)
            || matches!(execution, ExecutionAt::ClosingMarkProxy(_))))
    {
        Ok(())
    } else {
        Err("ineligible intent clock")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn basket_and_single_orders_share_the_same_strict_clock() {
        let scales = ScaleSpec {
            money_scale: 2, price_scale: 2, quantity_scale: 0,
            money_increment: 1, price_increment: 1, quantity_increment: 1,
        };
        let identity = ReducerIdentity {
            execution_id: "run".into(), candidate_id: "candidate".into(),
            account_id: "wallet".into(), strategy_id: "strategy".into(),
            base_currency: "USD".into(), instrument: "asset".into(),
        };
        let single = UnifiedTargetIntent {
            phase: ExecutionPhase::Open, schedule: (),
            weights: ExactWeight { numerator: 1, denominator: 2 },
        };
        let basket = UnifiedTargetIntent {
            phase: ExecutionPhase::Open, schedule: (),
            weights: BTreeMap::from([("asset".into(), serde_json::json!(0.5))]),
        };
        let mut binding = IntentBinding::new(
            &identity, &scales, DecisionClock::Observed { source_ns: 90, available_ns: 99 },
            ExecutionAt::Open(100), false,
        );
        let basket_weight = basket.compile(&binding).unwrap();
        let single_weight = single.compile(&binding).unwrap();
        assert_eq!(basket_weight.numerator * single_weight.denominator,
            single_weight.numerator * basket_weight.denominator);
        for available_ns in [100, 101] {
            binding.clock = DecisionClock::Observed { source_ns: 90, available_ns };
            assert!(basket.compile(&binding).is_err());
            assert!(single.compile(&binding).is_err());
        }
        binding.clock = DecisionClock::PreScheduled;
        binding.execution = ExecutionAt::Close(100);
        assert!(basket.compile(&binding).is_err());
    }

    #[test]
    fn clock_is_strict_on_market_close_and_all_delayed_sources() {
        let scales = ScaleSpec {
            money_scale: 2,
            price_scale: 2,
            quantity_scale: 0,
            money_increment: 1,
            price_increment: 1,
            quantity_increment: 1,
        };
        let mut target = IntentBinding {
            strategy: "strategy",
            instrument: InstrumentSpec {
                instrument: "asset",
                currency: "USD",
                scales: &scales,
            },
            account: AccountRules {
                wallet: "wallet",
                simultaneous_bar_proxy: false,
            },
            lot_id: None,
            group_id: None,
            clock: DecisionClock::Observed { source_ns: 98, available_ns: 99 },
            execution: ExecutionAt::Open(100),
            expires: None,
        };
        assert!(target.validate(&Target::Quantity(0)).is_ok());
        target.clock = DecisionClock::Observed { source_ns: 98, available_ns: 100 };
        assert!(target.validate(&Target::Quantity(0)).is_err());
        target.account.simultaneous_bar_proxy = true;
        assert!(target.validate(&Target::Quantity(0)).is_err());
        target.clock = DecisionClock::Observed { source_ns: 100, available_ns: 100 };
        assert!(target.validate(&Target::Quantity(0)).is_ok());
        target.clock = DecisionClock::Observed { source_ns: 100, available_ns: 101 };
        assert!(target.validate(&Target::Quantity(0)).is_err());
        target.clock = DecisionClock::Observed { source_ns: 100, available_ns: 100 };
        target.execution = ExecutionAt::Close(100);
        assert!(target.validate(&Target::Quantity(0)).is_err());
        target.execution = ExecutionAt::Instant(100);
        assert!(target.validate(&Target::Quantity(0)).is_err());
    }
}
