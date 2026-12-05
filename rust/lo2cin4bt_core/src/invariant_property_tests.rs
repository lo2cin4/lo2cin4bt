//! Offline properties against production entry points. Reproduce by property, seed and case.
use crate::computed_fields::{prepare_computed_fields, ComputedFieldSpec};
use crate::unified_ledger::{Book, ClosingBalance, EventKind, Journal, JournalEvent, OpeningBalance, Posting, Unit};
use crate::unified_target_intent::{validate_clock, ExecutionAt};
use std::collections::BTreeMap;

pub(crate) const CASES: u64 = 1024;
pub(crate) const SEED: u64 = 0x84b2_52f2_c914_ac03;

pub(crate) struct Rng(u64);

impl Rng {
    pub(crate) fn below(&mut self, upper: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (value ^ (value >> 31)) % upper
    }
}

pub(crate) fn cases(id: &str, property: impl Fn(u64, &mut Rng) + std::panic::RefUnwindSafe) {
    let salt = id.bytes().fold(0_u64, |value, byte| value.wrapping_mul(31).wrapping_add(u64::from(byte)));
    for case in 0..CASES {
        let seed = SEED ^ salt ^ case;
        if let Err(error) = std::panic::catch_unwind(|| property(case, &mut Rng(seed))) {
            eprintln!("S2_COUNTEREXAMPLE property={id} case={case} seed={seed:#018x}");
            std::panic::resume_unwind(error);
        }
    }
    println!("S2_PROPERTY {id} {CASES} {SEED:#018x}");
}

#[test]
fn s2_property_causal_clock() {
    cases("causal_clock", |case, rng| {
        let cutoff = match case % 4 {
            0 => i64::MIN + 10,
            1 => i64::MAX - 10,
            _ => rng.below(1_000_000) as i64,
        };
        let ready = cutoff + rng.below(7) as i64 - 3;
        let source = ready + rng.below(5) as i64 - 2;
        let proxy = rng.below(2) == 0;
        let accepted = source <= ready && (ready < cutoff || (proxy && source == cutoff && ready == cutoff));
        assert_eq!(validate_clock(source, ready, ExecutionAt::Open(cutoff), proxy).is_ok(), accepted);
        assert_eq!(validate_clock(source, ready, ExecutionAt::Close(cutoff), proxy).is_ok(), source <= ready && ready < cutoff);
    });
}

#[test]
fn s2_property_future_perturbation() {
    use crate::daily_rank::{DailyRankConditionInput, evaluate_condition};
    use crate::futures_lot_rank::{NavObservation, rank_previous};
    use std::collections::BTreeSet;
    let specs: Vec<ComputedFieldSpec> = serde_json::from_value(serde_json::json!([
        {"name":"fast","op":"indicator.sma","source":"close","period":3},
        {"name":"slow","op":"indicator.sma","source":"close","period":6}
    ])).unwrap();
    let dates = vec!["2024-01-02".to_owned(); 32];
    let crossover: DailyRankConditionInput = serde_json::from_value(serde_json::json!({
        "field":"fast","op":"crosses_above","right_field":"slow"
    })).unwrap();
    let universe = BTreeSet::from(["left".into(), "right".into()]);
    cases("future_perturbation", |_, rng| {
        let base: Vec<_> = (0..32).map(|_| 100.0 + rng.below(1000) as f64).collect();
        let prefix = 6 + rng.below(25) as usize;
        let mut changed = base.clone();
        for price in &mut changed[prefix..] {
            *price = if rng.below(3) == 0 { f64::NAN } else { 1.0e12 + rng.below(900) as f64 };
        }
        let compute = |prices| prepare_computed_fields(prices, &BTreeMap::new(), &dates, 32, 1, &specs).unwrap();
        let first = compute(&base);
        let second = compute(&changed);
        for name in ["fast","slow"] {
            let field = |table: &crate::computed_fields::PreparedComputedFields| {
                table.fields[name].iter().take(prefix).map(|value| value.to_bits()).collect::<Vec<_>>()
            };
            assert_eq!(field(&first), field(&second));
        }
        let left = evaluate_condition(&crossover, &first.fields, 32, 1).unwrap();
        let right = evaluate_condition(&crossover, &second.fields, 32, 1).unwrap();
        assert_eq!(left[..prefix], right[..prefix]);
        let nav = |name: &str, formation_period, nav_atoms, available| NavObservation {
            strategy: name.into(), formation_period, nav_atoms,
            source_ns: available - 1, available_ns: available,
        };
        let mut rows = vec![nav("left",1,100,9),nav("right",1,90,9),nav("right",2,100,12)];
        let before = rank_previous(&[1,2,3],2,10,&universe,1,&rows).unwrap();
        rows[2].nav_atoms = i128::from(rng.below(u64::MAX)) + 1;
        assert_eq!(rank_previous(&[1,2,3],2,10,&universe,1,&rows).unwrap(), before);
        rows[1].available_ns = 10;
        assert!(rank_previous(&[1,2,3],2,10,&universe,1,&rows).is_err());
    });
}

#[test]
fn s2_property_ledger_bridges_and_signed_funding() {
    cases("ledger_bridges", |case, rng| {
        let start = 1_000_000_i128;
        let signed = (1 + rng.below(800_000) as i128) * if case % 2 == 0 { 1 } else { -1 };
        let opening = BTreeMap::from([("wallet".into(), OpeningBalance { currency: "USD".into(), cash: start, marked_assets: 0 })]);
        let mut book = Journal::new(opening, 4).unwrap();
        let leg = |role, atoms| Posting { wallet: "wallet".into(), unit: Unit::Money("USD".into()), book: role, atoms };
        let good = JournalEvent { id: "funding".into(), timestamp_ns: 1, sequence: 1, kind: EventKind::Funding,
                                  postings: vec![leg(Book::Cash, signed), leg(Book::Pnl, -signed)] };
        let mut wrong = good.clone();
        wrong.postings[1].atoms -= 1;
        let expected = BTreeMap::from([("wallet".into(), ClosingBalance { cash: start + signed, equity: start + signed })]);
        assert!(book.commit(&[wrong], &expected).is_err());
        assert_eq!(book.wallet("wallet").unwrap().cash, start);
        assert!(book.commit(std::slice::from_ref(&good), &expected).is_ok());
        assert!(book.commit(&[good], &expected).is_err());
        assert_eq!(book.wallet("wallet"), expected.get("wallet").copied());
    });
}

#[test]
fn s2_property_numeric_limits() {
    use crate::cash_quantity::round_half_even;
    use crate::perpetual_account_data::decimal_to_atoms;
    cases("numeric_limits", |case, rng| {
        let amount = match case % 5 {
            0 => i128::MAX,
            1 => i128::MIN,
            2 => i128::from(i64::MAX) + 1,
            3 => i128::from(i64::MIN) - 1,
            _ => i128::from(rng.below(1_000_000) as i64 - 500_000),
        };
        assert_eq!(round_half_even(amount, 1).ok(), i64::try_from(amount).ok());
        let rate = (rng.below(1_000_000) as i64) - 500_000;
        assert_eq!(decimal_to_atoms(&rate.to_string(), 0, false).unwrap(), rate);
        assert_eq!(decimal_to_atoms(&rate.to_string(), 0, true).is_ok(), rate > 0);
    });
}
