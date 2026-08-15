use std::collections::BTreeMap;

use lo2cin4bt_core::canonical_parameter_suffix;
use serde_json::json;

#[test]
fn decimal_scale_inputs_converge_to_the_phase0_candidate_suffix() {
    let two_point_zero = BTreeMap::from([
        ("entry_drop_pct".to_string(), json!(2.0)),
        ("hold_bars".to_string(), json!(1)),
    ]);
    let two_point_zero_zero = BTreeMap::from([
        ("entry_drop_pct".to_string(), json!(2.00)),
        ("hold_bars".to_string(), json!(1)),
    ]);

    let first = canonical_parameter_suffix(&two_point_zero).unwrap();
    let second = canonical_parameter_suffix(&two_point_zero_zero).unwrap();

    assert_eq!(first, "entry_drop_pct_2p0_hold_bars_1");
    assert_eq!(second, first);
}
