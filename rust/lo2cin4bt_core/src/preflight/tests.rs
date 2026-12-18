use super::*;

const FIXTURES: &str = include_str!(
    "../../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
);

fn sample() -> Value {
    let mut v = serde_json::from_str::<Value>(FIXTURES).unwrap()["requests"][1].clone();
    let request: EngineRequestV2 = serde_json::from_value(v.clone()).unwrap();
    v["request_hash"] = json!(request.computed_hash().unwrap());
    v
}

fn prepare_sample(raw: Value) -> Result<Value, Diagnostic> {
    command(
        false,
        json!({"rules_version":RULES_VERSION,"request":raw,"options":{"admission_intent":"compatibility_verification"}}),
        &|| false,
    )
}

#[test]
fn sealed_bundle_reuse_is_strict_even_without_file_access() {
    let hash = "a".repeat(64);
    let valid = json!({"source_run_id":"-".repeat(80),"bundle_id":format!("mdbv3-sha256-{hash}"),"content_hash":hash});
    let check = |value| {
        let mut raw = sample();
        raw["data_requirements"]["provider_config"]["sealed_bundle_reuse"] = value;
        let typed: EngineRequestV2 = serde_json::from_value(raw.clone()).unwrap();
        raw["request_hash"] = json!(typed.computed_hash().unwrap());
        prepare_sample(raw)
    };
    check(valid.clone()).unwrap();
    let mut invalid = vec![Value::Null, json!([]), json!({}), json!("local")];
    for name in ["", "../run", "a/b", "CON", "Prn", "nul", "COM1", "lPt9", "a ", &"x".repeat(81)] {
        let mut value = valid.clone();
        value["source_run_id"] = json!(name);
        invalid.push(value);
    }
    for (field, value) in [
        ("extra", json!("unknown")),
        ("bundle_id", json!(format!("mdbv3-sha256-{}", "A".repeat(64)))),
        ("bundle_id", json!(hash)),
        ("content_hash", json!("a".repeat(63))),
        ("content_hash", json!("A".repeat(64))),
        ("content_hash", json!("b".repeat(64))),
        ("source_run_id", json!(123)),
    ] {
        let mut pin = valid.clone();
        pin[field] = value;
        invalid.push(pin);
    }
    for pin in invalid {
        let error = check(pin.clone()).unwrap_err();
        assert_eq!(error.code, "invalid_sealed_bundle_reuse", "{pin}: {error:?}");
        assert_eq!(error.field_path, "data.sealed_bundle_reuse");
    }
}

#[test]
fn s2_property_preflight_plan_hash() {
    let request = sample();
    let plan = prepare_sample(request.clone()).unwrap();
    crate::invariant_property_tests::cases("preflight_plan_hash", |case, rng| {
        let original = plan["plan_hash"].as_str().unwrap();
        let mut mismatch = original.as_bytes().to_vec();
        let position = rng.below(64) as usize;
        mismatch[position] = if mismatch[position] == b'0' { b'1' } else { b'0' };
        let mut payload = json!({"request":request,"rules_version":RULES_VERSION,"options":{"admission_intent":"compatibility_verification"},
            "plan_hash":String::from_utf8(mismatch).unwrap(),"sealed_manifest":{},"bundle_root":"unused"});
        assert_eq!(command(true, payload.clone(), &|| false).unwrap_err().code, "stale_plan_hash");
        let mut invalid = request.clone();
        let fee = (1 + rng.below(100)) as f64 / 10_000.0;
        invalid["simulation"]["fill_model"]["cost"]["transaction_cost"] = json!(fee);
        invalid["simulation"]["fill_model"]["cost"]["slippage"] = json!(-fee / 2.0);
        let typed: EngineRequestV2 = serde_json::from_value(invalid.clone()).unwrap();
        invalid["request_hash"] = json!(typed.computed_hash().unwrap());
        assert_eq!(prepare_sample(invalid).unwrap_err().field_path, "simulation.fill_model.cost.slippage");
        if case % 2 == 0 {
            payload["plan_hash"] = plan["plan_hash"].clone();
            payload["options"] = json!({"admission_intent":"new_run"});
            assert!(command(true, payload, &|| false).is_err());
        }
    });
}

#[test]
fn prepare_has_no_source_or_result_dependency() {
    let request = sample();
    let plan = prepare_sample(request.clone()).unwrap();
    assert_eq!(plan["request_digest"], request["request_hash"]);
    assert_eq!(plan["plan_hash"].as_str().unwrap().len(), 64);
    assert_eq!(plan, prepare_sample(request).unwrap());
    assert!(plan["required_evidence"]
        .as_array()
        .unwrap()
        .contains(&json!("execution_rows")));
}

#[test]
fn rules_and_request_commitment_rejected_before_source_io() {
    let request = sample();
    let prepared = prepare_sample(request.clone()).unwrap();
    let mut payload = json!({"request":request,"rules_version":RULES_VERSION,"options":{"admission_intent":"compatibility_verification"},"plan_hash":"forged","sealed_manifest":{},"bundle_root":"unused"});
    assert_eq!(
        command(true, payload.clone(), &|| false).unwrap_err().code,
        "stale_plan_hash"
    );
    payload["plan_hash"] = prepared["plan_hash"].clone();
    payload["rules_version"] = json!("retired");
    assert_eq!(
        command(true, payload.clone(), &|| false).unwrap_err().code,
        "stale_rules_version"
    );
    payload["rules_version"] = json!(RULES_VERSION);
    assert_eq!(
        command(true, payload, &|| false).unwrap_err().field_path,
        "sealed_manifest"
    );
}

#[test]
fn unsupported_financial_terms_are_rejected_without_market_inputs() {
    for (path, value, expected) in [
        (
            "/simulation/cash_quantity_capability",
            json!({"schema_version":"cash_quantity_execution.v99"}),
            "cash_quantity_runtime_adapter_unavailable",
        ),
        (
            "/simulation/perpetual_execution_spec",
            json!({"schema_version":"perpetual_execution_request.v1"}),
            "unsupported_perpetual_version",
        ),
        (
            "/simulation/risk/max_gross_exposure",
            json!(99),
            "leverage_limit_exceeded",
        ),
        (
            "/simulation/account/idle_cash_interest_policy",
            json!({"rate_feature_id":"rate","day_count":"late"}),
            "invalid_idle_cash_interest_policy",
        ),
    ] {
        let mut raw = sample();
        let (parent, key) = path.rsplit_once('/').unwrap();
        raw.pointer_mut(parent).unwrap()[key] = value;
        assert_eq!(prepare_sample(raw).unwrap_err().code, expected);
    }
}

fn account_requests() -> Vec<Value> {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/preflight-account-contracts.json"
    ))
    .unwrap()
}

#[test]
fn prepared_dispatch_matches_direct_execution_and_keeps_the_wire_route() {
    let options = Options {
        admission_intent: AdmissionIntent::CompatibilityVerification,
        ..Options::default()
    };
    for raw in account_requests() {
        let (request, plan) = plan_for(raw, RULES_VERSION, &options).unwrap();
        let direct = CompiledRoutePlan::compile(&request).unwrap();
        assert_eq!(plan.compiled, direct);
        assert_eq!(json!(plan)["route"], json!(direct.route));
        assert!(json!(plan).get("compiled").is_none());
        match direct.cash {
            Some(CashSchema::StockMargin) => {
                assert!(direct.uses_cash_portfolio());
                assert!(direct.capture_cash_evidence(false, false));
                assert_eq!(plan.capability_summary["account_model"], "stock_margin");
            }
            Some(CashSchema::Scheduled | CashSchema::NextOpen) => {
                assert_eq!(plan.capability_summary["account_model"], "cash_spot");
            }
            None => assert!(!direct.capture_cash_evidence(true, true)),
            _ => panic!("legacy cash adapters cannot pass preflight"),
        }
    }
}

#[test]
fn native_prepare_covers_account_models_and_wave_operations() {
    let requests = account_requests();
    let mut accounts = std::collections::BTreeSet::new();
    for raw in requests {
        let plan = prepare_sample(raw).unwrap();
        accounts.insert(
            plan["capability_summary"]["account_model"]
                .as_str()
                .unwrap()
                .to_string(),
        );
        assert!(!plan["required_evidence"].as_array().unwrap().is_empty());
    }
    assert_eq!(
        accounts,
        std::collections::BTreeSet::from_iter(
            ["legacy", "cash_spot", "stock_margin", "usdt_perpetual"].map(str::to_owned)
        )
    );
}

#[test]
fn signed_weight_limits_and_settled_interest_fail_before_io() {
    let requests = account_requests();
    let cash = &requests[4];
    for (weight, code) in [
        (-0.5, "negative_target_short_forbidden"),
        (1.5, "gross_exposure_exceeded"),
    ] {
        let mut raw = cash.clone();
        let weights = raw["strategy"]["decision_plan"]["allocation"]["weights"]
            .as_object_mut()
            .unwrap();
        *weights.values_mut().next().unwrap() = json!(weight);
        assert_eq!(prepare_sample(raw).unwrap_err().code, code);
    }
    let mut raw = requests[6].clone();
    raw["simulation"]["venue"]["settlement_days"] = json!(1);
    assert_eq!(
        prepare_sample(raw).unwrap_err().field_path,
        "simulation.venue.settlement_days"
    );
}

#[test]
fn competing_routes_have_a_specific_diagnostic() {
    let mut raw = account_requests()[2].clone();
    raw["simulation"]["fill_model"]["position_policy"] =
        json!({"on_entry_signal_while_holding":"reset_timer"});
    let diagnostic = prepare_sample(raw).unwrap_err();
    assert_eq!(diagnostic.code, "ambiguous_runtime_route");
    assert_eq!(diagnostic.field_path, "strategy.decision_plan");
}

#[test]
fn mutated_request_with_an_old_digest_is_rejected() {
    let mut raw = sample();
    raw["request_id"] = json!("changed-after-prepare");
    let d = prepare_sample(raw).unwrap_err();
    assert!(d.message.contains("request_hash"));
}

#[test]
fn provider_market_identity_must_agree_with_perpetual_account() {
    let mut raw = account_requests()
        .into_iter()
        .find(|r| r["simulation"].get("perpetual_execution_spec").is_some())
        .unwrap();
    raw["data_requirements"]["provider_config"]["provider_options"]["market_type"] = json!("spot");
    assert_eq!(
        prepare_sample(raw).unwrap_err().code,
        "perpetual_market_identity_mismatch"
    );
}

#[test]
fn acquisition_cannot_select_another_market_by_omitting_duplicate_provider_name() {
    let mut request = account_requests()
        .into_iter()
        .find(|r| r["simulation"].get("perpetual_execution_spec").is_some())
        .unwrap();
    let config = &mut request["data_requirements"]["provider_config"];
    config.as_object_mut().unwrap().remove("provider");
    config["provider_options"]["market_type"] = json!("spot");
    assert_eq!(
        prepare_sample(request).unwrap_err().code,
        "perpetual_market_identity_mismatch"
    );
    let mut request = sample();
    request["data_requirements"]["provider_config"]["market_type"] = json!("usdt_perpetual");
    assert_eq!(
        prepare_sample(request).unwrap_err().field_path,
        "simulation.perpetual_execution_spec"
    );
}

#[test]
fn preopen_reference_targets_share_execution_shape_and_workflow_constraints() {
    let sample = account_requests().pop().unwrap();
    assert!(prepare_sample(sample.clone()).is_ok());
    let mut weight = sample.clone();
    let mut weights = weight["simulation"]["fill_model"]["actions"][0]["weights"]
        .as_object()
        .unwrap()
        .clone();
    *weights.values_mut().next().unwrap() = json!(0.5);
    weight["simulation"]["fill_model"]["actions"][0]["weights"] = Value::Object(weights);
    let mut batch = sample;
    batch["workflow"]["workflow_id"] = json!("parameter_matrix");
    batch["workflow"]["run_scope"] = json!("matrix_batch");
    for (mut request, path) in [
        (weight, "simulation.fill_model.actions"),
        (batch, "workflow"),
    ] {
        let typed: EngineRequestV2 = serde_json::from_value(request.clone()).unwrap();
        request["request_hash"] = json!(typed.computed_hash().unwrap());
        let error = prepare_sample(request).unwrap_err();
        assert_eq!(error.code, "execution_capability_unsupported_route");
        assert_eq!(error.field_path, path);
    }
}

#[test]
fn preflight_rejects_invalid_fill_components_individually() {
    let base = sample();
    for (field, value) in [
        ("/cost/slippage", json!(-0.001)),
        ("/cost/transaction_cost", json!(-0.0001)),
        ("/cost/short_borrow_rate_annual", json!(-0.01)),
        ("/cost/borrow_day_count", json!(0)),
        ("/cost/borrow_day_count", json!(-1)),
        ("/margin/maintenance_margin_ratio", json!(1.1)),
        ("/margin/maintenance_margin_ratio", json!(0)),
        ("/min_order_delta", json!(-0.01)),
        ("/liquidity/max_fill_fraction", json!(1.1)),
        ("/liquidity/max_fill_fraction", json!(0)),
        ("/liquidity/max_fill_fraction", json!(-0.01)),
        ("/time_in_force", json!("unknown")),
        ("/atomic_batch", Value::Null),
    ] {
        let mut raw = base.clone();
        *raw["simulation"]["fill_model"].pointer_mut(field).unwrap() = value;
        let req: EngineRequestV2 = serde_json::from_value(raw.clone()).unwrap();
        raw["request_hash"] = json!(req.computed_hash().unwrap());
        let d = prepare_sample(raw).unwrap_err();
        assert_eq!(
            d.field_path,
            format!("simulation.fill_model{}", field.replace('/', "."))
        );
    }
}

#[test]
fn preflight_rejects_retired_pipeline_duplicate_clock_and_unbounded_provider() {
    for (ptr, value, hint) in [
        (
            "/strategy/decision_plan/factor_pipeline",
            json!({"lookback":2}),
            "computed_fields",
        ),
        (
            "/data_requirements/provider_config/bar_time",
            json!({}),
            "bar_time",
        ),
        (
            "/data_requirements/provider_config/stream_binding",
            json!({}),
            "stream_binding",
        ),
        ("/data_requirements/start_date", json!(" "), "start_date"),
        ("/data_requirements/end_date", json!(""), "end_date"),
    ] {
        let mut raw = sample();
        let (p, k) = ptr.rsplit_once('/').unwrap();
        raw.pointer_mut(p).unwrap()[k] = value;
        let req: EngineRequestV2 = serde_json::from_value(raw.clone()).unwrap();
        raw["request_hash"] = json!(req.computed_hash().unwrap());
        let err = prepare_sample(raw).unwrap_err();
        assert!(err.message.contains(hint), "{err:?}");
    }
}

fn expect_request_rejection(mut raw: Value, ptr: &str, value: Value) {
    let (parent, key) = ptr.rsplit_once('/').unwrap();
    raw.pointer_mut(parent).unwrap()[key] = value;
    if let Ok(typed) = serde_json::from_value::<EngineRequestV2>(raw.clone()) {
        raw["request_hash"] = json!(typed.computed_hash().unwrap());
    }
    let d = prepare_sample(raw).expect_err(ptr);
    assert!(
        !d.message.contains("request_hash does not match"),
        "{ptr}: {d:?}"
    );
}

#[test]
fn preflight_rejects_malformed_request_identity_workflow_and_feature_contracts() {
    let fixtures = account_requests();
    for (n, path, value) in [
        (2, "/surplus", json!(true)),
        (2, "/schema_version", json!("retired")),
        (2, "/contract_id", json!("other")),
        (2, "/request_id", json!(" ")),
        (2, "/strategy/strategy_mode_id", json!("other")),
        (2, "/strategy/strategy_profile_id", json!("other")),
        (2, "/strategy/strategy_preset_id", json!("other")),
        (2, "/workflow/workflow_id", json!("other")),
        (2, "/workflow/run_scope", json!("other")),
        (2, "/workflow/resolved_parameters", json!({"undeclared":1})),
        (3, "/workflow/parameter_domains", json!({})),
        (
            2,
            "/data_requirements/bundle_schema_version",
            json!("retired"),
        ),
        (2, "/data_requirements/symbols", json!([])),
        (2, "/data_requirements/bar_time", json!({})),
        (
            2,
            "/data_requirements/provider_config/frequency",
            json!("daily"),
        ),
        (
            3,
            "/strategy/decision_plan/allocation/method",
            json!("undeclared"),
        ),
        (
            5,
            "/strategy/decision_plan/allocation/method",
            json!("position_state"),
        ),
        (2, "/data_requirements/external_features", json!({})),
        (2, "/data_requirements/external_features", json!([3])),
        (
            2,
            "/data_requirements/external_features/0/surplus",
            json!(true),
        ),
        (
            2,
            "/data_requirements/external_features/0/alignment/destination_timezone",
            json!("Pacific/Fiji"),
        ),
        (
            2,
            "/strategy/decision_plan/computed_fields/0/evaluation_domain/feature_id",
            json!("undeclared"),
        ),
        (
            2,
            "/strategy/decision_plan/computed_fields/0/source",
            json!("open"),
        ),
        (
            2,
            "/strategy/decision_plan/required_operations",
            json!(["unknown.operation"]),
        ),
        (
            2,
            "/strategy/decision_plan/required_actions",
            json!(["unknown_action"]),
        ),
    ] {
        expect_request_rejection(fixtures[n].clone(), path, value);
    }
    let f = &fixtures[2]["data_requirements"]["external_features"][0];
    expect_request_rejection(
        fixtures[2].clone(),
        "/data_requirements/external_features",
        json!([f, f]),
    );
}

#[test]
fn preflight_rejects_incompatible_cash_currency_settlement_and_risk_terms() {
    let f = account_requests();
    for (n, path, value) in [
        (4, "/simulation/unused", json!(true)),
        (4, "/simulation/instrument_terms", Value::Null),
        (4, "/simulation/instrument_terms", json!([3])),
        (4, "/simulation/instrument_terms/0/symbol", json!(" ")),
        (
            4,
            "/simulation/instrument_terms/0/instrument_id",
            json!(" "),
        ),
        (
            4,
            "/simulation/instrument_terms/0/settlement_currency",
            json!("usd"),
        ),
        (
            4,
            "/simulation/instrument_terms/0/settlement_currency",
            json!("EUR"),
        ),
        (
            4,
            "/simulation/instrument_terms/0/corporate_action_status",
            json!("unknown"),
        ),
        (4, "/simulation/instrument_terms/0/extra", json!(1)),
        (
            4,
            "/simulation/instrument_terms/0/symbol",
            json!("UNDECLARED"),
        ),
        (
            4,
            "/simulation/cash_quantity_capability/instrument_policies",
            json!({"UNDECLARED":{}}),
        ),
        (
            4,
            "/simulation/cash_quantity_capability/schema_version",
            json!("unknown"),
        ),
        (
            4,
            "/simulation/account/dividend_reinvestment_policy",
            Value::Null,
        ),
        (
            4,
            "/simulation/account/dividend_reinvestment_policy/mode",
            json!("unknown"),
        ),
        (4, "/simulation/account/starting_balance", json!(0)),
        (4, "/simulation/account/leverage_limit", json!(0)),
        (4, "/simulation/account/position_mode", json!("hedging")),
        (4, "/simulation/venue/routing", json!("external")),
        (4, "/simulation/clock/event_ordering", json!("unordered")),
        (4, "/simulation/risk/max_gross_exposure", json!(0)),
        (4, "/simulation/risk/allow_short", Value::Null),
        (4, "/simulation/risk/allow_short", json!(true)),
        (5, "/simulation/instrument_terms", json!([])),
        (
            6,
            "/simulation/account/idle_cash_interest_policy/extra",
            json!(1),
        ),
        (
            6,
            "/simulation/account/idle_cash_interest_policy/day_count",
            json!("ACT/0"),
        ),
        (
            6,
            "/simulation/account/idle_cash_interest_policy/rate_feature_id",
            json!("unknown_curve"),
        ),
        (6, "/simulation/venue/settlement_days", json!(1)),
        (
            6,
            "/data_requirements/external_features/0/availability/model",
            json!("assumed"),
        ),
    ] {
        expect_request_rejection(f[n].clone(), path, value);
    }
    let term = &f[4]["simulation"]["instrument_terms"][0];
    expect_request_rejection(
        f[4].clone(),
        "/simulation/instrument_terms",
        json!([term, term]),
    );
}

#[test]
fn preflight_rejects_perpetual_wallet_owner_and_timeline_conflicts() {
    let f = account_requests();
    for (n, path, value) in [
        (0, "/simulation/account/base_currency", json!("EUR")),
        (
            0,
            "/simulation/perpetual_execution_spec/account/identity/execution_id",
            json!("other"),
        ),
        (
            0,
            "/simulation/perpetual_execution_spec/account/initial_wallet",
            json!("1"),
        ),
        (0, "/simulation/venue/settlement_days", json!(1)),
        (
            0,
            "/data_requirements/provider_config/market_type",
            json!("spot"),
        ),
        (
            0,
            "/data_requirements/provider_config/provider_options/account_inputs/mark_interval",
            json!("7m"),
        ),
        (0, "/simulation/fill_model/time_in_force", json!("gtc")),
        (
            0,
            "/simulation/fill_model/position_policy/on_entry_signal_while_holding",
            json!("unknown"),
        ),
        (0, "/simulation/fill_model/actions/0/price", json!("close")),
        (
            0,
            "/simulation/fill_model/actions/1/action",
            json!("flatten"),
        ),
        (0, "/simulation/fill_model/actions/1/offset_bars", json!(0)),
        (1, "/simulation/fill_model/actions/1/price", json!("close")),
        (
            0,
            "/simulation/fill_model/execution_model",
            json!("retired"),
        ),
        (0, "/simulation/cash_quantity_capability", json!({})),
    ] {
        expect_request_rejection(f[n].clone(), path, value);
    }
}

#[test]
fn preflight_rejects_invalid_estimated_count_and_output_evidence() {
    expect_request_rejection(sample(), "/workflow/combo_guard/selected_count", json!(-1));
    let q = sample();
    let positive = prepare_sample(q.clone()).unwrap();
    let cap_id = &positive["capability_summary"]["output_capability_id"];
    for (key, code) in [
        (
            "artifact_contract_id",
            "execution_capability_missing_output_combination_evidence",
        ),
        (
            "producer_evidence",
            "execution_capability_missing_output_producer_evidence",
        ),
        (
            "writer_evidence",
            "execution_capability_missing_output_reader_writer_evidence",
        ),
        (
            "reader_evidence",
            "execution_capability_missing_output_reader_writer_evidence",
        ),
        (
            "acceptance_tests",
            "execution_capability_missing_output_acceptance_tests",
        ),
    ] {
        let mut authority: Value = serde_json::from_str(include_str!(
            "../../../../backtester/contracts/runtime/execution-capability-authority-v1.json"
        ))
        .unwrap();
        let cap = authority["output_capabilities"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|c| &c["capability_id"] == cap_id)
            .unwrap();
        cap[key] = Value::Null;
        let err = command(
            false,
            json!({"rules_version":RULES_VERSION,"request":q,"options":{"authority":authority}}),
            &|| false,
        )
        .unwrap_err();
        assert_eq!(err.code, code);
    }
}

#[test]
fn declared_calendar_schedule_rejects_each_invalid_action_shape() {
    let mut req = account_requests()[4].clone();
    let decision = &mut req["strategy"]["decision_plan"];
    decision["signals"] =
        json!({"entry":{"op":"calendar.event_date"},"exit":{"op":"calendar.event_date"}});
    let schedule = json!([
        {"signal":"entry","price":"open","action":"set_target_weights","offset_bars":0,"weights":{"A":1}},
        {"signal":"exit","price":"close","action":"set_target_weights","offset_bars":0,"weights":{"A":0}}
    ]);
    req["simulation"]["fill_model"]["actions"] = schedule.clone();
    terms::validate(&req).unwrap();
    for (key, value, code) in [
        ("signal", json!("exit"), "invalid_calendar_actions"),
        ("price", json!("mid"), "invalid_calendar_phase"),
        ("offset_bars", json!(1), "invalid_calendar_offset"),
        ("action", json!("unknown"), "invalid_calendar_target"),
    ] {
        let mut q = req.clone();
        q["simulation"]["fill_model"]["actions"][0][key] = value;
        assert_eq!(terms::validate(&q).unwrap_err().code, code);
    }
    req["simulation"]["fill_model"]["actions"] = json!([]);
    assert_eq!(
        terms::validate(&req).unwrap_err().code,
        "invalid_calendar_actions"
    );
}

#[test]
fn admission_rejects_invalid_asof_window_relation_and_capability_usage() {
    let inputs = account_requests();
    for (n, path, value) in [
        (
            8,
            "/data_requirements/external_features/0/alignment",
            Value::Null,
        ),
        (
            8,
            "/data_requirements/external_features/0/alignment/policy_version",
            json!("unpublished"),
        ),
        (
            8,
            "/data_requirements/external_features/0/alignment/session_relation",
            json!("future"),
        ),
        (
            8,
            "/data_requirements/external_features/1/alignment/carry_policy",
            json!("indefinite"),
        ),
        (
            8,
            "/data_requirements/evaluation_policy/contract_version",
            json!("retired"),
        ),
        (8, "/workflow/window", Value::Null),
        (8, "/workflow/window/history_start", json!("2022-02-30")),
        (8, "/workflow/window/end", json!("1900-01-01")),
        (8, "/strategy/decision_plan/allocation/op", json!("gt")),
        (
            8,
            "/strategy/decision_plan/computed_fields/0/op",
            json!("target.event_window"),
        ),
        (
            8,
            "/strategy/decision_plan/required_operations",
            json!(["calendar.first_session"]),
        ),
        (
            8,
            "/strategy/decision_plan/required_actions",
            json!(["unregistered"]),
        ),
        (6, "/strategy/decision_plan/required_operations", json!([])),
    ] {
        expect_request_rejection(inputs[n].clone(), path, value);
    }
}

#[test]
fn capability_authority_rejects_workflow_output_and_evidence_mismatches() {
    let fixtures = account_requests();
    for (n, options, expected) in [
        (
            4,
            json!({"input_validation":true}),
            "execution_capability_invalid_validation_input",
        ),
        (
            4,
            json!({"requested_materialization":"summary_only"}),
            "cash_output_not_admitted",
        ),
        (
            1,
            json!({"requested_materialization":"unknown"}),
            "execution_capability_unknown_materialization",
        ),
        (
            5,
            json!({"requested_materialization":"summary_only"}),
            "execution_capability_unsupported_combination",
        ),
    ] {
        let error = command(
            false,
            json!({"request":fixtures[n],"rules_version":RULES_VERSION,"options":options}),
            &|| false,
        )
        .unwrap_err();
        assert_eq!(error.code, expected);
    }
    for (n, path, value) in [
        (
            0,
            "/outputs/metricstracker/benchmark_symbol",
            json!("UNDECLARED"),
        ),
        (3, "/workflow/run_scope", json!("validation_train_window")),
        (8, "/strategy/strategy_profile_id", json!("unknown")),
        (8, "/workflow/workflow_id", json!("unknown")),
    ] {
        expect_request_rejection(fixtures[n].clone(), path, value);
    }
    let req = &fixtures[8];
    let full = prepare_sample(req.clone()).unwrap();
    let cap_id = &full["capability_summary"]["output_capability_id"];
    let canonical: Value = serde_json::from_str(include_str!(
        "../../../../backtester/contracts/runtime/execution-capability-authority-v1.json"
    ))
    .unwrap();
    for (path, value, expected) in [
        (
            "/candidate_detail_contract/required_for_materializations",
            json!([]),
            "execution_capability_missing_artifact_contract",
        ),
        (
            "/output_capabilities",
            json!([]),
            "execution_capability_missing_output_combination_evidence",
        ),
        (
            "/reference_alignment_policies/asof_available.v1/status",
            json!("reserved"),
            "execution_capability_reserved_alignment_policy",
        ),
        (
            "/reference_alignment_policies/asof_available.v1/policy_version",
            json!("internal"),
            "execution_capability_unknown_alignment_policy",
        ),
        (
            "/operation_usage_capabilities/pairs_by_usage_site/multi_asset.indicators",
            json!([]),
            "execution_capability_undeclared_building_block_usage",
        ),
    ] {
        let mut authority = canonical.clone();
        *authority.pointer_mut(path).unwrap() = value;
        let err = command(
            false,
            json!({"request":req,"rules_version":RULES_VERSION,"options":{"authority":authority}}),
            &|| false,
        )
        .unwrap_err();
        assert_eq!(err.code, expected, "{path}: {err:?}");
    }
    let mut duplicated = canonical;
    let choices = duplicated["output_capabilities"].as_array_mut().unwrap();
    let existing = choices
        .iter()
        .find(|c| &c["capability_id"] == cap_id)
        .unwrap()
        .clone();
    choices.push(existing);
    let err = command(
        false,
        json!({"request":req,"rules_version":RULES_VERSION,"options":{"authority":duplicated}}),
        &|| false,
    )
    .unwrap_err();
    assert_eq!(
        err.code,
        "execution_capability_missing_output_combination_evidence"
    );
}

#[test]
fn native_prepare_checks_calendar_window_start_before_acquisition() {
    let mut raw = account_requests()[2].clone();
    for (calendar, start, valid) in [
        ("XNYS", "2000-01-01", true),
        ("XNYS", "today", false),
        ("XNYS", "2000-01-01T00:00:00", false),
        ("XNYS", "2000-01-01T00:00:00.1234567890Z", false),
        ("CRYPTO_24_7", "2262-04-11", false),
        ("XKRX", "1955-12-31T23:59:59Z", false),
        ("XKRX", "1956-01-01T09:00:00+09:00", true),
        ("XKRX", "2050-12-31", true),
        ("XKRX", "2050-12-31T00:00:00.000000001Z", false),
    ] {
        raw["data_requirements"]["bar_time"]["session_model"]["calendar_id"] = json!(calendar);
        raw["data_requirements"]["start_date"] = json!(start);
        let verdict = terms::validate(&raw);
        assert_eq!(verdict.is_ok(), valid, "{calendar} {start}: {verdict:?}");
        if !valid {
            assert_eq!(
                verdict.unwrap_err().field_path,
                "data_requirements.start_date"
            );
        }
    }

    raw["data_requirements"]["start_date"] = json!("2000-01-01");
    raw["data_requirements"]["external_features"] = json!([{"calendar_id":"XKRX",
        "source":{"kind":"provider_bars","window":{"start":"1955-12-31"}}}]);
    assert_eq!(
        terms::validate(&raw).unwrap_err().field_path,
        "data_requirements.external_features[0].source.window.start"
    );
}

#[test]
fn authority_restriction_cannot_replace_a_compiled_evidence_reference() {
    let request = sample();
    let id = prepare_sample(request.clone()).unwrap()["capability_summary"]["output_capability_id"]
        .clone();
    for (key, field, code) in [
        (
            "reader_evidence",
            "symbol",
            "execution_capability_missing_output_reader_writer_evidence",
        ),
        (
            "producer_evidence",
            "path",
            "execution_capability_missing_output_producer_evidence",
        ),
        (
            "acceptance_tests",
            "test",
            "execution_capability_missing_output_acceptance_tests",
        ),
    ] {
        let mut restriction: Value = serde_json::from_str(include_str!(
            "../../../../backtester/contracts/runtime/execution-capability-authority-v1.json"
        ))
        .unwrap();
        let cap = restriction["output_capabilities"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|v| v["capability_id"] == id)
            .unwrap();
        cap[key][0][field] = json!("not_a_compiled_evidence_reference");
        let err = command(
            false,
            json!({"request":request,"rules_version":RULES_VERSION,"options":{"admission_intent":"compatibility_verification","authority":restriction}}),
            &|| false,
        )
        .unwrap_err();
        assert_eq!(err.code, code);
    }
}

#[test]
fn cash_wfa_prepare_requires_a_canonical_window_only_after_slicing() {
    let prepare_wfa = |mut request: Value, mut options: Value| {
        options["admission_intent"] = json!(AdmissionIntent::CompatibilityVerification);
        let typed: EngineRequestV2 = serde_json::from_value(request.clone()).unwrap();
        request["request_hash"] = json!(typed.computed_hash().unwrap());
        command(
            false,
            json!({"rules_version": RULES_VERSION, "request": request, "options": options}),
            &|| false,
        )
    };

    let mut author = account_requests()[3].clone();
    let strategy_id = author["strategy"]["strategy_id"]
        .as_str()
        .unwrap()
        .replace(":parameter_matrix:", ":walk_forward_analysis:");
    author["strategy"]["strategy_id"] = json!(strategy_id);
    author["workflow"]["workflow_id"] = json!("walk_forward_analysis");
    author["workflow"]["run_scope"] = json!("single");
    author["workflow"]["window"] = Value::Null;
    for options in [json!({"input_validation": true}), json!({"compilation": true})] {
        let plan = prepare_wfa(author.clone(), options).unwrap();
        assert_eq!(plan["capability_summary"]["account_model"], "cash_spot");
    }

    for scope in ["validation_train_window", "validation_test_window"] {
        let mut request = author.clone();
        request["workflow"]["run_scope"] = json!(scope);
        request["workflow"]["window"] = json!({
            "history_start": "2024-01-02",
            "start": "2024-01-03",
            "end": "2024-02-01"
        });
        assert!(prepare_wfa(request.clone(), json!({})).is_ok());

        for (field, value, expected_field) in [
            ("history_start", "", "history_start"),
            ("start", "", "start"),
            ("end", "", "end"),
            ("start", " \t", "start"),
            ("start", "2024-13-01", "start"),
            ("start", "2025-05-04", "end"),
            ("history_start", "2024-01-04", "start"),
        ] {
            let mut bad = request.clone();
            bad["workflow"]["window"][field] = json!(value);
            let err = prepare_wfa(bad, json!({})).expect_err(field);
            assert_eq!(err.code, "invalid_workflow_window");
            assert_eq!(err.field_path, format!("workflow.window.{expected_field}"));
        }
    }
}

#[test]
fn published_capabilities_match_native_contracts() {
    use crate::engine_service::EngineOperation;
    use crate::strategy_compiler::{capabilities, OPS};
    use std::collections::BTreeSet;

    let catalog = capabilities();
    assert_eq!(catalog["schema_version"], "strategy_capabilities.v1");
    let schema: Value = serde_json::from_str(include_str!(
        "../../../../backtester/contracts/runtime/engine-request-v2.schema.json"
    )).unwrap();
    let operations = &schema["$defs"]["decisionPlan"]["properties"]["required_operations"]["items"]["enum"];
    for ids in catalog["operations_by_usage_site"].as_object().unwrap().values() {
        for id in ids.as_array().unwrap() {
            assert_eq!(OPS["alias_map"][id.as_str().unwrap()], *id);
            assert!(operations.as_array().unwrap().contains(id), "{id}");
            serde_json::from_value::<crate::engine_request::OperationId>(id.clone()).unwrap();
        }
    }
    for mode in [BalanceMode::Cash, BalanceMode::NormalizedEquity, BalanceMode::PortfolioWeightsV1] {
        assert!(schema["$defs"]["account"]["properties"]["balance_mode"]["enum"]
            .as_array().unwrap().contains(&json!(mode)));
    }
    let mut services = BTreeSet::new();
    for operation in EngineOperation::ALL {
        let value = serde_json::to_value(operation).unwrap();
        assert!(services.insert(value.as_str().unwrap().to_owned()));
        assert_eq!(serde_json::from_value::<EngineOperation>(value).unwrap(), *operation);
    }
    assert!(services.contains("desktop_backtest_execute") && services.contains("desktop_wfa_execute"));
    let providers = catalog["connectors"].as_object().unwrap();
    assert!(!providers.contains_key("xlsx"));
    assert_eq!(providers["yfinance"]["connector_id"], crate::yahoo_market_data_ingress::YAHOO_CONNECTOR_ID);
    for id in ["binance", "coinbase", "futu", "ibkr", "csv", "parquet"] {
        assert_eq!(providers[id]["connector_id"], format!("{id}_rust_v1"));
    }
    for item in catalog["output_combinations"].as_array().unwrap() {
        assert!(!item["account_models"].as_array().unwrap().contains(&json!("legacy")));
        assert!(!item["workflow_ids"].as_array().unwrap().contains(&json!("statanalyser")));
    }
}

#[test]
fn building_block_catalog_keeps_registration_separate_from_execution() {
    use crate::strategy_compiler::{capabilities, OPS};
    let catalog = capabilities();
    let blocks = catalog["building_blocks"].as_array().unwrap();
    let mut ids = std::collections::BTreeSet::new();
    let registered = OPS["ops"].as_array().unwrap();
    assert_eq!(catalog["registered_operation_count"], registered.len());
    assert!(registered.len() >= 81);
    for (id, left, right) in [
        ("cross_asset.ratio", "numerator_symbol", "denominator_symbol"),
        ("cross_asset.spread", "left_symbol", "right_symbol"),
    ] {
        let block = blocks.iter().find(|b| b["id"] == id).unwrap();
        assert_eq!(block["usage_sites"], json!(["multi_asset.indicators"]));
        assert_eq!(block["path"], "computed_fields[]");
        assert_eq!(block["params_schema"]["required"], json!([left, right]));
        assert_eq!(block["params_schema"]["properties"]["field"]["default"], "close");
        let fragment = &block["fragment"];
        assert_eq!(fragment["op"], id);
        assert_eq!(fragment[left], "XLY");
        assert_eq!(fragment[right], "XLP");
        assert_eq!(fragment["field"], "close");
    }
    for block in blocks {
        assert!(ids.insert(block["id"].as_str().unwrap()));
        assert!(!block["path"].as_str().unwrap().is_empty());
        if matches!(block["surface"].as_str(), Some("result" | "template")) {
            assert!(block.get("fragment").is_none());
        } else {
            assert!(!block["fragment"].is_null());
        }
    }
    for op in registered {
        let block = blocks.iter().find(|b| b["id"] == op["canonical_id"]).unwrap();
        assert_eq!(block["params_schema"], op["params_schema"]);
        for (site, ops) in catalog["operations_by_usage_site"].as_object().unwrap() {
            assert_eq!(block["usage_sites"].as_array().unwrap().contains(&json!(site)),
                ops.as_array().unwrap().contains(&block["id"]));
        }
    }
    for id in ["FirstBreakout", "FixedExpiry", "ACT/360", "portfolio_weights_v1", "XBSP",
        "stateful", "min_hold_sessions", "weekly_to_daily", "target_exposure", "extend_hold",
        "two_sided_percentage", "force_rebalance_on_unchanged_membership", "composition_correlation_matrix.v1"] {
        assert!(ids.contains(id), "{id}");
    }
    assert_eq!(catalog["strategy_blocks"]["version"], 1);
}

#[test]
fn registry_evidence_and_hashes_resolve_in_a_source_checkout() {
    use crate::strategy_compiler::OPS;
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    for op in OPS["ops"].as_array().unwrap() {
        let mut has_test = false;
        for evidence in op["evidence_paths"].as_array().unwrap() {
            let path = evidence.as_str().unwrap();
            assert!(!path.ends_with(".py") && root.join(path).exists(), "{path}");
            has_test |= path.ends_with(".rs") && std::fs::read_to_string(root.join(path)).unwrap().contains("#[test]");
        }
        assert!(has_test, "{}", op["canonical_id"]);
        let implementation = &op["implementation"];
        let mut hashes = Vec::new();
        for (path, expected) in implementation["source_hashes"].as_object().unwrap() {
            let source = std::fs::read_to_string(root.join(path)).unwrap().replace("\r\n", "\n");
            let hash = crate::strategy_sources::digest(source.as_bytes());
            assert_eq!(*expected, hash, "{path}");
            hashes.push(format!("{path}:{hash}"));
        }
        assert_eq!(implementation["source_hash"], crate::strategy_sources::digest(hashes.join("\n").as_bytes()));
    }
}

#[test]
fn new_runs_reject_historical_accounts_and_plan_intents_cannot_be_swapped() {
    let request = sample();
    let mut input = json!({"request":request,"rules_version":RULES_VERSION});
    assert_eq!(command(false, input.clone(), &|| false).unwrap_err().code, "normalized_equity_new_run_retired");
    input["options"] = json!({"admission_intent":"historical_read"});
    let read = command(false, input.clone(), &|| false).unwrap();
    input["options"] = json!({"admission_intent":"compatibility_verification"});
    let verify = command(false, input, &|| false).unwrap();
    assert_ne!(read["plan_hash"], verify["plan_hash"]);
}
