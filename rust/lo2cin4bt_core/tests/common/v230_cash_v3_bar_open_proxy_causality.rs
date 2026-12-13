use super::*;

use lo2cin4bt_core::cash_quantity_contract;

use arrow_array::Float64Array;
use cash_quantity_contract::parse_optional_capability;
use lo2cin4bt_core::{execute_engine_request_v3, EngineRequestExecutionV3Input, EngineRequestV2};

fn capability_v1() -> Value {
    json!({
        "schema_version": "cash_quantity_execution.v1",
        "model": "cash_spot_quantity",
        "account_scope": "cash",
        "position_scope": "long_only_netting",
        "settlement_scope": "single_currency",
        "base_currency": "USD",
        "order_type": "market",
        "time_in_force": "ioc",
        "price_basis": "raw_tradable",
        "price_scale": 2,
        "quantity_scale": 0,
        "money_scale": 2,
        "price_increment": 1,
        "quantity_increment": 1,
        "money_increment": 1,
        "rounding": "round_half_even",
        "sizing_rounding": "floor_to_quantity_increment",
        "fee_model": {
            "kind": "fixed_plus_notional_bps",
            "fixed_fee_atoms": "0",
            "notional_bps": 0,
            "fee_currency": "USD"
        },
        "slippage_model": {"kind": "basis_points", "bps": 0},
        "settlement_currency_source": {
            "provider": "market-data",
            "connector": "sealed-currency-v1",
            "canonical_source_id": "instrument_currency",
            "instrument": "SYNTH",
            "currency_field": "settlement_currency",
            "source_identity": "resolver:synthetic:SYNTH:USD"
        },
        "raw_price_source": {
            "basis": "raw_tradable",
            "instrument_price_field": "close",
            "execution_price_field": "open",
            "provider": "market-data",
            "connector": "sealed-ohlcv-v1",
            "canonical_source_id": "execution_1d",
            "source_identity": "synthetic:execution_1d:SYNTH:raw:v1",
            "corporate_action_policy": "reject_if_unresolved"
        },
        "capacity_policy": {
            "kind": "prior_completed_bar",
            "quantity_field": "volume",
            "completed_at_field": "close_timestamp",
            "source_id_field": "source_row_id",
            "identity_field": "source_identity",
            "max_fills_per_order": 1
        }
    })
}

fn capability_v2() -> Value {
    let mut capability = capability_v1();
    capability["schema_version"] = json!("cash_quantity_execution.v2");
    capability["execution_timing"] = json!({"mode":"strict_next_execution_open_quote"});
    capability
}

fn capability_v3() -> Value {
    let mut capability = capability_v1();
    capability["schema_version"] = json!("cash_quantity_execution.v3");
    capability["execution_timing"] = json!({"mode":"next_bar_open_proxy"});
    capability
}

fn simulation_with(capability: Value) -> Value {
    json!({"cash_quantity_capability": capability})
}

#[test]
fn v3_bar_open_proxy_capability_is_admitted_without_quote_evidence() {
    let capability = capability_v3();
    assert!(
        parse_optional_capability(&simulation_with(capability)).is_ok(),
        "v3 next_bar_open_proxy must be admitted as its own mode; it does not require or fabricate cash_open_quote_evidence"
    );
}

#[test]
fn v1_and_strict_v2_capability_contracts_remain_unchanged() {
    assert!(parse_optional_capability(&simulation_with(capability_v1())).is_ok());
    assert!(parse_optional_capability(&simulation_with(capability_v2())).is_ok());

    let mut v1_with_timing = capability_v1();
    v1_with_timing["execution_timing"] = json!({"mode":"next_bar_open_proxy"});
    assert!(parse_optional_capability(&simulation_with(v1_with_timing)).is_err());

    let mut v2_with_proxy = capability_v2();
    v2_with_proxy["execution_timing"]["mode"] = json!("next_bar_open_proxy");
    assert!(parse_optional_capability(&simulation_with(v2_with_proxy)).is_err());
}

#[test]
fn v3_timing_shape_is_explicit_and_closed_to_unknown_fields() {
    let mut missing_timing = capability_v3();
    missing_timing
        .as_object_mut()
        .expect("capability object")
        .remove("execution_timing");
    assert!(parse_optional_capability(&simulation_with(missing_timing)).is_err());

    let mut null_timing = capability_v3();
    null_timing["execution_timing"] = Value::Null;
    assert!(parse_optional_capability(&simulation_with(null_timing)).is_err());

    let mut wrong_mode = capability_v3();
    wrong_mode["execution_timing"]["mode"] = json!("next_bar_open");
    assert!(parse_optional_capability(&simulation_with(wrong_mode)).is_err());

    let mut unknown_timing_field = capability_v3();
    unknown_timing_field["execution_timing"]["fallback"] = json!("daily_open");
    assert!(parse_optional_capability(&simulation_with(unknown_timing_field)).is_err());

    let mut unknown_capability_field = capability_v3();
    unknown_capability_field["implicit_timing"] = json!(true);
    assert!(parse_optional_capability(&simulation_with(unknown_capability_field)).is_err());
}

const ENGINE_REQUEST_FIXTURES_V3: &str = include_str!(
    "../../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
);
const EXTERNAL_FEATURE_TIME_FIXTURE_V3: &str = include_str!(
    "../../../../backtester/contracts/runtime/examples/external-feature-time-v1.example.json"
);

#[derive(Clone, Copy)]
struct DestinationBar {
    open_atoms: &'static str,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: f64,
}

const BASE_DESTINATION: DestinationBar = DestinationBar {
    open_atoms: "12000",
    open: 120.0,
    high: 130.0,
    low: 110.0,
    close: 125.0,
    volume: 1000.0,
};

struct SealedV3Fixture {
    _allocator: TempDir,
    _output: TempDir,
    bundle: MarketDataBundleV3,
    root: String,
}

fn v3_request() -> EngineRequestV2 {
    let fixtures: Value =
        serde_json::from_str(ENGINE_REQUEST_FIXTURES_V3).expect("engine request fixtures");
    let mut request = fixtures["requests"][0].clone();
    request["strategy"]["strategy_profile_id"] = json!("selection_timing_portfolio");
    request["strategy"]["strategy_preset_id"] = json!("single_asset_signal");
    request["strategy"]["profile_contract"]["preset_id"] = json!("single_asset_signal");
    let external_feature: Value = serde_json::from_str(EXTERNAL_FEATURE_TIME_FIXTURE_V3)
        .expect("typed external feature contract");
    request["strategy"]["stream_binding"]["execution_stream_id"] = json!("execution_1d");
    request["strategy"]["stream_binding"]["decision_stream_id"] = json!("execution_1d");
    request["strategy"]["decision_plan"]["signals"] = json!({
        "entry":{"field":"close","op":"gt","right":0.0},
        "exit":{"field":"close","op":"gt","right":1.0e20},
        "side":"long",
        "target_weight":1
    });
    request["strategy"]["decision_plan"]["allocation"] =
        json!({"method":"position_state","cash_policy":"keep_unallocated_cash"});
    request["strategy"]["decision_plan"]["required_operations"] = json!(["gt", "lt"]);
    request["strategy"]["decision_plan"]["required_actions"] = json!(["enter", "exit"]);
    request["strategy"]["stream_binding"]["execution_stream_id"] = json!("execution_1d");
    request["strategy"]["stream_binding"]["decision_stream_id"] = json!("execution_1d");
    request["data_requirements"]["symbols"] = json!(["SNDK"]);
    request["data_requirements"]["start_date"] = json!("2024-03-08");
    request["data_requirements"]["end_date"] = json!("2024-07-05");
    request["data_requirements"]["bar_time"]["streams"][0]["stream_id"] = json!("execution_1d");
    request["data_requirements"]["bar_time"]["price_model"]["price_basis"] = json!("raw");
    request["data_requirements"]["bar_time"]["price_model"]["corporate_action_policy"] =
        json!("not_available");
    request["data_requirements"]["external_features"] = json!([external_feature]);
    request["data_requirements"]["benchmark"] = Value::Null;
    if let Some(provider_cfg) = request["data_requirements"]["provider_config"].as_object_mut() {
        provider_cfg.remove("benchmark");
    }
    request["strategy"]["profile_contract"]["symbol_count"] = json!(1);
    request["strategy"]["profile_contract"]["universe_scan"] = json!(false);
    request["strategy"]["profile_contract"]["entry_signal_defined"] = json!(true);
    request["strategy"]["profile_contract"]["exit_signal_defined"] = json!(true);
    request["strategy"]["profile_contract"]["allocation_method"] = json!("position_state");
    request["workflow"]["window"] = json!({
        "history_start":"2024-03-08",
        "start":"2024-03-11",
        "end":"2024-07-05"
    });
    request["simulation"]["fill_model"]["timing"] = json!("timeline");
    request["simulation"]["fill_model"]["actions"] = json!([
        {"signal":"entry","offset_bars":1,"price":"open","action":"enter"},
        {"signal":"exit","offset_bars":1,"price":"open","action":"exit"}
    ]);
    request["simulation"]["cash_quantity_capability"] = capability_v3();
    request["simulation"]["instrument_terms"] = json!([{
        "symbol": "SNDK",
        "instrument_id": "SNDK",
        "settlement_currency": "USD",
        "corporate_action_status": "none"
    }]);
    request["simulation"]["cash_quantity_capability"]["settlement_currency_source"]["instrument"] =
        json!("SNDK");
    request["simulation"]["cash_quantity_capability"]["settlement_currency_source"]
        ["source_identity"] = json!("resolver:synthetic:SNDK:USD");
    request["simulation"]["cash_quantity_capability"]["raw_price_source"]["source_identity"] =
        json!("provider:synthetic:SNDK:raw");
    request["simulation"]["cash_quantity_capability"]["fee_model"]["fixed_fee_atoms"] = json!("5");
    request["simulation"]["cash_quantity_capability"]["fee_model"]["notional_bps"] = json!(25);
    request["simulation"]["cash_quantity_capability"]["slippage_model"]["bps"] = json!(100);
    request["simulation"]["account"]["starting_balance"] = json!(650.0);
    request["simulation"]["account"]["starting_balance_atoms"] = json!("65000");
    if let Some(account) = request["simulation"]["account"].as_object_mut() {
        account.remove("dividend_settlement_policy");
        account.remove("dividend_reinvestment_policy");
    }
    request["request_hash"] = json!("");
    let mut typed: EngineRequestV2 = serde_json::from_value(request).expect("v3 cash request");
    typed.request_hash = typed.computed_hash().expect("request hash");
    typed.validate().expect("v3 request contract validation");
    typed
}

fn r02_partial_ioc_request() -> EngineRequestV2 {
    let mut value = serde_json::to_value(v3_request()).expect("cash v3 request JSON");
    value["simulation"]["account"]["starting_balance"] = json!(1000.0);
    value["simulation"]["account"]["starting_balance_atoms"] = json!("100000");
    value["simulation"]["cash_quantity_capability"]["fee_model"]["fixed_fee_atoms"] = json!("0");
    value["simulation"]["cash_quantity_capability"]["fee_model"]["notional_bps"] = json!(0);
    value["simulation"]["cash_quantity_capability"]["slippage_model"]["bps"] = json!(0);
    value["request_hash"] = json!("");
    let mut request: EngineRequestV2 =
        serde_json::from_value(value).expect("typed R02 cash v3 request");
    request.request_hash = request.computed_hash().expect("R02 request hash");
    request.validate().expect("R02 request contract validation");
    request
}

#[test]
fn cash_v3_instrument_terms_are_typed_and_bound_to_the_request_symbols() {
    let request = v3_request();
    let terms = request.simulation.instrument_terms.as_ref().expect("terms");
    assert_eq!(terms.len(), 1);
    assert_eq!(terms[0].symbol, "SNDK");
    assert_eq!(terms[0].instrument_id, "SNDK");
    assert_eq!(terms[0].settlement_currency, "USD");
}

#[test]
fn cash_v3_instrument_terms_fail_closed_on_symbol_or_currency_mismatch() {
    let mut symbol_mismatch = v3_request();
    symbol_mismatch
        .simulation
        .instrument_terms
        .as_mut()
        .unwrap()[0]
        .symbol = "OTHER".into();
    symbol_mismatch.request_hash = symbol_mismatch.computed_hash().expect("request hash");
    assert!(symbol_mismatch
        .validate()
        .expect_err("term symbol must match data requirements")
        .to_string()
        .contains("symbols must exactly match"));

    let mut currency_mismatch = v3_request();
    currency_mismatch
        .simulation
        .instrument_terms
        .as_mut()
        .unwrap()[0]
        .settlement_currency = "CAD".into();
    currency_mismatch.request_hash = currency_mismatch.computed_hash().expect("request hash");
    assert!(currency_mismatch
        .validate()
        .expect_err("term currency must match capability")
        .to_string()
        .contains("must match capability base_currency"));
}

fn file_hash_for_descriptor(path: &Path) -> String {
    file_hash(path)
}

fn rewrite_parquet(path: &Path, mutate: impl FnOnce(&RecordBatch) -> Vec<ArrayRef>) {
    let batch = {
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(File::open(path).expect("parquet input"))
                .expect("parquet reader builder")
                .build()
                .expect("parquet reader");
        reader
            .into_iter()
            .next()
            .expect("one fixture batch")
            .expect("fixture batch")
    };
    let schema = batch.schema();
    let updated =
        RecordBatch::try_new(Arc::clone(&schema), mutate(&batch)).expect("rewritten parquet batch");
    let mut writer =
        ArrowWriter::try_new(File::create(path).expect("parquet output"), schema, None)
            .expect("parquet writer");
    writer.write(&updated).expect("write parquet batch");
    writer.close().expect("close parquet writer");
}

fn update_artifact_hash(descriptor: &mut Value, path: &Path) {
    let hash = file_hash_for_descriptor(path);
    descriptor["content_hash"] = json!(hash);
    descriptor["capability"]["expected_hash"] = json!(hash);
}

fn mutate_v3_bar_tables(
    case: &mut SealCase,
    destination: DestinationBar,
    equal_cutoff: bool,
    final_close_override: Option<f64>,
    prior_capacity_override: Option<f64>,
) {
    let execution_descriptor = &case.input.request.execution_artifact;
    let execution_path = PathBuf::from(&execution_descriptor.artifact_root)
        .join(&execution_descriptor.artifact_relative_path);
    let destination_open_ns = ns("2024-07-03T13:30:00Z");
    rewrite_parquet(&execution_path, |batch| {
        let ids = batch
            .column_by_name("source_row_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let mut columns = batch.columns().to_vec();
        let values = |name: &str| {
            batch
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .values()
                .to_vec()
        };
        for (name, mut field_values) in [
            ("open", values("open")),
            ("high", values("high")),
            ("low", values("low")),
            ("close", values("close")),
            ("volume", values("volume")),
        ] {
            for (row, value) in field_values.iter_mut().enumerate() {
                match ids.value(row) {
                    "sndk-20240705" if final_close_override.is_some() => {
                        if name == "high" || name == "close" {
                            *value = final_close_override.unwrap();
                        }
                    }
                    "sndk-20240311" => {
                        *value = match name {
                            "open" => 90.0,
                            "high" => 101.0,
                            "low" => 89.0,
                            "close" => 100.0,
                            "volume" => prior_capacity_override.unwrap_or(100.0),
                            _ => unreachable!(),
                        };
                    }
                    "sndk-20240703" => {
                        *value = match name {
                            "open" => destination.open,
                            "high" => destination.high,
                            "low" => destination.low,
                            "close" => destination.close,
                            "volume" => destination.volume,
                            _ => unreachable!(),
                        };
                    }
                    _ => {}
                }
            }
            let column_index = batch.schema().index_of(name).expect("OHLC field index");
            columns[column_index] = Arc::new(Float64Array::from(field_values)) as ArrayRef;
        }
        if equal_cutoff {
            let availability_index = batch.schema().index_of("available_timestamp").unwrap();
            let availability = batch
                .column(availability_index)
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .unwrap();
            let mut values = availability.values().to_vec();
            for (row, value) in values.iter_mut().enumerate() {
                if ids.value(row) == "sndk-20240311" {
                    *value = destination_open_ns;
                }
            }
            columns[availability_index] =
                Arc::new(TimestampNanosecondArray::from(values).with_timezone("UTC")) as ArrayRef;
        }
        columns
    });
    let mut execution_descriptor = serde_json::to_value(&case.input.request.execution_artifact)
        .expect("execution descriptor json");
    update_artifact_hash(&mut execution_descriptor, &execution_path);
    case.input.request.execution_artifact =
        serde_json::from_value(execution_descriptor).expect("updated execution descriptor");

    let cash_descriptor = case
        .input
        .request
        .cash_evidence_artifact
        .as_mut()
        .expect("cash capacity sidecar descriptor");
    let cash_path =
        PathBuf::from(&cash_descriptor.artifact_root).join(&cash_descriptor.artifact_relative_path);
    rewrite_parquet(&cash_path, |batch| {
        let ids = batch
            .column_by_name("source_row_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let mut columns = batch.columns().to_vec();
        for name in ["raw_price_atoms", "price_field"] {
            let array = batch
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let mut values = array
                .iter()
                .map(|value| value.unwrap().to_owned())
                .collect::<Vec<_>>();
            for (row, value) in values.iter_mut().enumerate() {
                match (ids.value(row), name) {
                    ("sndk-20240311", "raw_price_atoms") => *value = "10000".to_owned(),
                    ("sndk-20240311", "price_field") => *value = "close".to_owned(),
                    ("sndk-20240703", "raw_price_atoms") => {
                        *value = destination.open_atoms.to_owned()
                    }
                    ("sndk-20240703", "price_field") => *value = "open".to_owned(),
                    _ => {}
                }
            }
            let column_index = batch.schema().index_of(name).unwrap();
            columns[column_index] = Arc::new(StringArray::from(values)) as ArrayRef;
        }
        if equal_cutoff {
            let availability_index = batch.schema().index_of("available_timestamp").unwrap();
            let availability = batch
                .column(availability_index)
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .unwrap();
            let mut values = availability.values().to_vec();
            for (row, value) in values.iter_mut().enumerate() {
                if ids.value(row) == "sndk-20240311" {
                    *value = destination_open_ns;
                }
            }
            columns[availability_index] =
                Arc::new(TimestampNanosecondArray::from(values).with_timezone("UTC")) as ArrayRef;
        }
        columns
    });
    let mut cash_descriptor_value =
        serde_json::to_value(&*cash_descriptor).expect("cash evidence descriptor json");
    update_artifact_hash(&mut cash_descriptor_value, &cash_path);
    *cash_descriptor =
        serde_json::from_value(cash_descriptor_value).expect("updated cash evidence descriptor");
}

fn rewrite_cash_evidence_as_v2(cash_path: &Path, execution_path: &Path) {
    let execution_reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(execution_path).expect("execution parquet"),
    )
    .expect("execution reader builder")
    .build()
    .expect("execution reader");
    let execution = execution_reader
        .into_iter()
        .next()
        .expect("execution batch")
        .expect("valid execution batch");
    let ids = execution
        .column_by_name("source_row_id")
        .expect("source row IDs")
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("string row IDs");
    let opens = execution
        .column_by_name("open")
        .expect("open prices")
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("float64 open prices");
    let closes = execution
        .column_by_name("close")
        .expect("close prices")
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("float64 close prices");
    let volumes = execution
        .column_by_name("volume")
        .expect("bar volume")
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("float64 volumes");
    let prices = (0..execution.num_rows())
        .map(|row| {
            (
                ids.value(row).to_owned(),
                format!("{:.0}", opens.value(row) * 100.0),
                format!("{:.0}", closes.value(row) * 100.0),
                volumes.value(row),
            )
        })
        .map(|(id, open, close, volume)| (id, (open, close, volume)))
        .collect::<std::collections::BTreeMap<_, _>>();

    let input_reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(cash_path).expect("cash evidence parquet"),
    )
    .expect("cash evidence reader builder")
    .build()
    .expect("cash evidence reader");
    let input = input_reader
        .into_iter()
        .next()
        .expect("cash evidence batch")
        .expect("valid cash evidence batch");
    let row_ids = input
        .column_by_name("source_row_id")
        .expect("cash source row IDs")
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("cash string row IDs");
    let open_atoms = (0..input.num_rows())
        .map(|row| {
            prices
                .get(row_ids.value(row))
                .expect("parent OHLC identity")
                .0
                .clone()
        })
        .collect::<Vec<_>>();
    let close_atoms = (0..input.num_rows())
        .map(|row| {
            prices
                .get(row_ids.value(row))
                .expect("parent OHLC identity")
                .1
                .clone()
        })
        .collect::<Vec<_>>();
    let capacity_source_ids = input
        .column_by_name("capacity_source_row_id")
        .expect("capacity source IDs")
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("string capacity source IDs");
    let quantity_scales = input
        .column_by_name("quantity_scale")
        .expect("quantity scales")
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("int64 quantity scales");
    let capacity_atoms = (0..input.num_rows())
        .map(|row| {
            let capacity_source = capacity_source_ids.value(row);
            if capacity_source == row_ids.value(row) {
                return "0".to_owned();
            }
            let scale = quantity_scales.value(row);
            let volume = prices
                .get(capacity_source)
                .expect("capacity source parent row")
                .2;
            format!("{:.0}", volume * 10_f64.powi(scale as i32))
        })
        .collect::<Vec<_>>();
    let mut fields = Vec::new();
    let mut columns: Vec<ArrayRef> = Vec::new();
    for name in [
        "source_row_id",
        "stream_id",
        "symbol",
        "instrument_id",
        "event_timestamp",
        "available_timestamp",
        "session_label",
        "open_price_atoms",
        "close_price_atoms",
        "price_scale",
        "price_increment",
        "raw_price_source_identity",
        "price_basis",
        "corporate_action_status",
        "capacity_atoms",
        "quantity_scale",
        "quantity_increment",
        "capacity_completed_at",
        "capacity_source_row_id",
        "capacity_source_identity",
        "settlement_currency",
        "currency_source_identity",
        "money_scale",
        "money_increment",
    ] {
        if name == "open_price_atoms" || name == "close_price_atoms" {
            fields.push(Field::new(name, DataType::Utf8, false));
            let values = if name == "open_price_atoms" {
                &open_atoms
            } else {
                &close_atoms
            };
            columns.push(Arc::new(StringArray::from(values.clone())) as ArrayRef);
        } else if name == "capacity_atoms" {
            fields.push(Field::new(name, DataType::Utf8, false));
            columns.push(Arc::new(StringArray::from(capacity_atoms.clone())) as ArrayRef);
        } else {
            let column = Arc::clone(input.column_by_name(name).expect("v1 field {name}"));
            fields.push(Field::new(name, column.data_type().clone(), false));
            columns.push(column);
        }
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), columns).expect("v2 cash evidence batch");
    let mut writer =
        ArrowWriter::try_new(File::create(cash_path).expect("cash output"), schema, None)
            .expect("cash parquet writer");
    writer.write(&batch).expect("write v2 cash evidence");
    writer.close().expect("close v2 cash evidence");
}

fn v2_ordered_fields(fields: &mut Value) {
    let old = fields.as_array().expect("v1 ordered fields").clone();
    let mut updated = Vec::new();
    for field in old {
        match field["name"].as_str().expect("field name") {
            "raw_price_atoms" => {
                let mut open = field.clone();
                open["name"] = json!("open_price_atoms");
                open["semantic_role"] = json!("raw_tradable_open_price_atoms");
                let mut close = field;
                close["name"] = json!("close_price_atoms");
                close["semantic_role"] = json!("raw_tradable_close_price_atoms");
                updated.extend([open, close]);
            }
            "external_execution_sequence" | "price_field" => {}
            _ => updated.push(field),
        }
    }
    *fields = json!(updated);
}

fn seal_v3_fixture_with_role(
    destination: DestinationBar,
    equal_cutoff: bool,
    dual_price: bool,
    final_close_override: Option<f64>,
    prior_capacity_override: Option<f64>,
) -> SealedV3Fixture {
    let mut case = seal_case(&[]);
    mutate_v3_bar_tables(
        &mut case,
        destination,
        equal_cutoff,
        final_close_override,
        prior_capacity_override,
    );
    let execution_descriptor = &case.input.request.execution_artifact;
    let execution_path = PathBuf::from(&execution_descriptor.artifact_root)
        .join(&execution_descriptor.artifact_relative_path);
    let cash_descriptor = case
        .input
        .request
        .cash_evidence_artifact
        .as_mut()
        .expect("cash evidence descriptor");
    let cash_path =
        PathBuf::from(&cash_descriptor.artifact_root).join(&cash_descriptor.artifact_relative_path);
    if dual_price {
        rewrite_cash_evidence_as_v2(&cash_path, &execution_path);
        let mut descriptor =
            serde_json::to_value(&*cash_descriptor).expect("cash evidence descriptor JSON");
        update_artifact_hash(&mut descriptor, &cash_path);
        descriptor["evidence_schema_version"] = json!("cash_execution_evidence.v2");
        *cash_descriptor = serde_json::from_value(descriptor).expect("v2 cash evidence descriptor");
    }
    case.input.request.cash_open_quote_artifact = None;
    case.input.request.aggregate_metadata.reserved_rows = 9;
    case.input.request.aggregate_metadata.reserved_encoded_bytes = 12_288;
    let mut draft =
        serde_json::to_value(&case.input.draft_manifest).expect("draft bundle manifest json");
    draft["execution_stream"]["price_basis"] = json!("raw");
    if dual_price {
        draft["tables"]["cash_execution_evidence"]["role"] = json!("cash_execution_evidence_v2");
        v2_ordered_fields(&mut draft["tables"]["cash_execution_evidence"]["ordered_fields"]);
    }
    draft["tables"]
        .as_object_mut()
        .expect("manifest tables object")
        .remove("cash_open_quote_evidence");
    draft["lineage"]["source_units"]
        .as_object_mut()
        .expect("lineage source units object")
        .remove("cash_open_quote_evidence");
    case.input.draft_manifest =
        serde_json::from_value(draft).expect("raw synthetic execution bars");
    let SealCase {
        _allocator,
        _output,
        input,
    } = case;
    let sealed = seal_market_data_bundle_v3_atomic_ingress(input)
        .expect("atomic ingress seals OHLC plus exact close/open sidecar rows");
    let bundle = serde_json::from_slice::<MarketDataBundleV3>(
        &std::fs::read(PathBuf::from(&sealed.bundle_root).join("manifest.json"))
            .expect("sealed manifest bytes"),
    )
    .expect("sealed synthetic OHLC bundle");
    SealedV3Fixture {
        _allocator,
        _output,
        bundle,
        root: sealed.bundle_root,
    }
}

fn seal_v3_fixture(destination: DestinationBar, equal_cutoff: bool) -> SealedV3Fixture {
    seal_v3_fixture_with_role(destination, equal_cutoff, true, None, None)
}

fn seal_v3_v1_fixture(destination: DestinationBar, equal_cutoff: bool) -> SealedV3Fixture {
    seal_v3_fixture_with_role(destination, equal_cutoff, false, None, None)
}

fn seal_v3_fixture_with_overflowing_final_close(destination: DestinationBar) -> SealedV3Fixture {
    seal_v3_fixture_with_role(
        destination,
        false,
        true,
        Some(20_000_000_000_000_000.0),
        None,
    )
}

fn seal_v3_r02_partial_ioc_fixture() -> SealedV3Fixture {
    seal_v3_fixture_with_role(
        DestinationBar {
            open_atoms: "11000",
            open: 110.0,
            high: 121.0,
            low: 100.0,
            close: 120.0,
            volume: 1000.0,
        },
        false,
        true,
        Some(120.0),
        Some(10.0),
    )
}

fn waiting_nav_sessions() -> Vec<(&'static str, &'static str, &'static str)> {
    vec![
        ("2024-07-01", "2024-07-01T13:30:00Z", "2024-07-01T20:00:00Z"),
        ("2024-07-02", "2024-07-02T13:30:00Z", "2024-07-02T20:00:00Z"),
        ("2024-07-03", "2024-07-03T13:30:00Z", "2024-07-03T17:00:00Z"),
        ("2024-07-05", "2024-07-05T13:30:00Z", "2024-07-05T20:00:00Z"),
        ("2024-07-08", "2024-07-08T13:30:00Z", "2024-07-08T20:00:00Z"),
        ("2024-07-09", "2024-07-09T13:30:00Z", "2024-07-09T20:00:00Z"),
        ("2024-07-10", "2024-07-10T13:30:00Z", "2024-07-10T20:00:00Z"),
    ]
}

fn t12_prehistory_sessions() -> Vec<(&'static str, &'static str, &'static str)> {
    vec![
        ("2024-01-02", "2024-01-02T14:30:00Z", "2024-01-02T21:00:00Z"),
        ("2024-01-03", "2024-01-03T14:30:00Z", "2024-01-03T21:00:00Z"),
        ("2024-01-04", "2024-01-04T14:30:00Z", "2024-01-04T21:00:00Z"),
        ("2024-01-05", "2024-01-05T14:30:00Z", "2024-01-05T21:00:00Z"),
        ("2024-01-08", "2024-01-08T14:30:00Z", "2024-01-08T21:00:00Z"),
        ("2024-01-09", "2024-01-09T14:30:00Z", "2024-01-09T21:00:00Z"),
        ("2024-01-10", "2024-01-10T14:30:00Z", "2024-01-10T21:00:00Z"),
        ("2024-01-11", "2024-01-11T14:30:00Z", "2024-01-11T21:00:00Z"),
    ]
}

fn write_waiting_nav_execution_rows_for_sessions(
    path: &Path,
    final_close: f64,
    late_close_index: Option<usize>,
    sessions: &[(&'static str, &'static str, &'static str)],
) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("source_row_id", DataType::Utf8, false),
        Field::new("execution_stream_id", DataType::Utf8, false),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("session_label", DataType::Utf8, false),
        Field::new(
            "event_timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new(
            "available_timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new("open", DataType::Float64, false),
        Field::new("high", DataType::Float64, false),
        Field::new("low", DataType::Float64, false),
        Field::new("close", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]));
    let closes = (1..=sessions.len())
        .map(|index| {
            if index == sessions.len() {
                final_close
            } else {
                index as f64
            }
        })
        .collect::<Vec<_>>();
    let opens = (0..sessions.len())
        .map(|index| if index == 5 { 4.75 } else { (index + 1) as f64 })
        .collect::<Vec<_>>();
    let highs = opens
        .iter()
        .zip(&closes)
        .map(|(open, close)| open.max(*close) + 0.5)
        .collect::<Vec<_>>();
    let lows = opens
        .iter()
        .zip(&closes)
        .map(|(open, close)| open.min(*close) - 0.5)
        .collect::<Vec<_>>();
    let events = sessions
        .iter()
        .map(|(_, _, close)| ns(close))
        .collect::<Vec<_>>();
    let available = events
        .iter()
        .enumerate()
        .map(|(index, event)| {
            event
                + if Some(index) == late_close_index {
                    250_000_000_000_000
                } else {
                    1_000_000_000
                }
        })
        .collect::<Vec<_>>();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(
                sessions
                    .iter()
                    .map(|(label, _, _)| format!("sndk-{label}"))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(vec!["execution_1d"; sessions.len()])),
            Arc::new(StringArray::from(vec!["SNDK"; sessions.len()])),
            Arc::new(StringArray::from(
                sessions
                    .iter()
                    .map(|(label, _, _)| *label)
                    .collect::<Vec<_>>(),
            )),
            Arc::new(TimestampNanosecondArray::from_iter_values(events).with_timezone("UTC")),
            Arc::new(TimestampNanosecondArray::from_iter_values(available).with_timezone("UTC")),
            Arc::new(Float64Array::from(opens.to_vec())),
            Arc::new(Float64Array::from(highs)),
            Arc::new(Float64Array::from(lows)),
            Arc::new(Float64Array::from(closes)),
            Arc::new(Float64Array::from(vec![1000.0; sessions.len()])),
        ],
    )
    .expect("seven-session execution bars");
    let mut writer =
        ArrowWriter::try_new(File::create(path).expect("execution output"), schema, None)
            .expect("execution parquet writer");
    writer
        .write(&batch)
        .expect("write seven-session execution bars");
    writer.close().expect("close seven-session execution bars");
}

fn write_waiting_nav_cash_rows_for_sessions(
    path: &Path,
    late_close_index: Option<usize>,
    sessions: &[(&'static str, &'static str, &'static str)],
) {
    let ids = sessions
        .iter()
        .map(|(label, _, _)| format!("sndk-{label}"))
        .collect::<Vec<_>>();
    let events = sessions
        .iter()
        .map(|(_, _, close)| ns(close))
        .collect::<Vec<_>>();
    let available = events
        .iter()
        .enumerate()
        .map(|(index, event)| {
            event
                + if Some(index) == late_close_index {
                    250_000_000_000_000
                } else {
                    1_000_000_000
                }
        })
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(vec![
        Field::new("source_row_id", DataType::Utf8, false),
        Field::new("stream_id", DataType::Utf8, false),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("instrument_id", DataType::Utf8, false),
        Field::new(
            "event_timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new(
            "available_timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new("external_execution_sequence", DataType::Int64, false),
        Field::new("session_label", DataType::Utf8, false),
        Field::new("raw_price_atoms", DataType::Utf8, false),
        Field::new("price_scale", DataType::Int64, false),
        Field::new("price_increment", DataType::Int64, false),
        Field::new("price_field", DataType::Utf8, false),
        Field::new("raw_price_source_identity", DataType::Utf8, false),
        Field::new("price_basis", DataType::Utf8, false),
        Field::new("corporate_action_status", DataType::Utf8, false),
        Field::new("capacity_atoms", DataType::Utf8, false),
        Field::new("quantity_scale", DataType::Int64, false),
        Field::new("quantity_increment", DataType::Int64, false),
        Field::new(
            "capacity_completed_at",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new("capacity_source_row_id", DataType::Utf8, false),
        Field::new("capacity_source_identity", DataType::Utf8, false),
        Field::new("settlement_currency", DataType::Utf8, false),
        Field::new("currency_source_identity", DataType::Utf8, false),
        Field::new("money_scale", DataType::Int64, false),
        Field::new("money_increment", DataType::Int64, false),
    ]));
    let capacity_events = (0usize..sessions.len())
        .map(|index| events[index.saturating_sub(1)])
        .collect::<Vec<_>>();
    let capacity_ids = (0usize..sessions.len())
        .map(|index| ids[index.saturating_sub(1)].clone())
        .collect::<Vec<_>>();
    let close_atoms = (1..=sessions.len())
        .map(|index| (index * 100).to_string())
        .collect::<Vec<_>>();
    let capacity_atoms = (0..sessions.len())
        .map(|index| {
            if index == 0 {
                "0".to_string()
            } else {
                "1000".to_string()
            }
        })
        .collect::<Vec<_>>();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(ids.clone())),
            Arc::new(StringArray::from(vec!["execution_1d"; sessions.len()])),
            Arc::new(StringArray::from(vec!["SNDK"; sessions.len()])),
            Arc::new(StringArray::from(vec!["SNDK"; sessions.len()])),
            Arc::new(TimestampNanosecondArray::from_iter_values(events).with_timezone("UTC")),
            Arc::new(TimestampNanosecondArray::from_iter_values(available).with_timezone("UTC")),
            Arc::new(Int64Array::from(
                (1..=sessions.len())
                    .map(|index| index as i64)
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                sessions
                    .iter()
                    .map(|(label, _, _)| *label)
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(close_atoms.to_vec())),
            Arc::new(Int64Array::from(vec![2_i64; sessions.len()])),
            Arc::new(Int64Array::from(vec![1_i64; sessions.len()])),
            Arc::new(StringArray::from(vec!["close"; sessions.len()])),
            Arc::new(StringArray::from(vec![
                "provider:synthetic:SNDK:raw";
                sessions.len()
            ])),
            Arc::new(StringArray::from(vec!["raw_tradable"; sessions.len()])),
            Arc::new(StringArray::from(vec!["none"; sessions.len()])),
            Arc::new(StringArray::from(capacity_atoms.to_vec())),
            Arc::new(Int64Array::from(vec![0_i64; sessions.len()])),
            Arc::new(Int64Array::from(vec![1_i64; sessions.len()])),
            Arc::new(
                TimestampNanosecondArray::from_iter_values(capacity_events).with_timezone("UTC"),
            ),
            Arc::new(StringArray::from(capacity_ids)),
            Arc::new(StringArray::from(vec![
                "provider:synthetic:SNDK:volume";
                sessions.len()
            ])),
            Arc::new(StringArray::from(vec!["USD"; sessions.len()])),
            Arc::new(StringArray::from(vec![
                "resolver:synthetic:SNDK:USD";
                sessions.len()
            ])),
            Arc::new(Int64Array::from(vec![2_i64; sessions.len()])),
            Arc::new(Int64Array::from(vec![1_i64; sessions.len()])),
        ],
    )
    .expect("seven-session cash evidence");
    let mut writer = ArrowWriter::try_new(
        File::create(path).expect("cash evidence output"),
        schema,
        None,
    )
    .expect("cash evidence parquet writer");
    writer
        .write(&batch)
        .expect("write seven-session cash evidence");
    writer.close().expect("close seven-session cash evidence");
}

fn seal_v3_waiting_nav_fixture_with_late_close(
    final_close: f64,
    late_close_index: Option<usize>,
) -> SealedV3Fixture {
    seal_v3_waiting_nav_fixture_for_sessions(final_close, late_close_index, &waiting_nav_sessions())
}

fn seal_v3_waiting_nav_fixture_for_sessions(
    final_close: f64,
    late_close_index: Option<usize>,
    sessions: &[(&'static str, &'static str, &'static str)],
) -> SealedV3Fixture {
    let mut case = seal_case(&[]);
    let execution_path = PathBuf::from(&case.input.request.execution_artifact.artifact_root)
        .join(&case.input.request.execution_artifact.artifact_relative_path);
    let cash_descriptor = case
        .input
        .request
        .cash_evidence_artifact
        .as_ref()
        .expect("cash evidence descriptor");
    let cash_path =
        PathBuf::from(&cash_descriptor.artifact_root).join(&cash_descriptor.artifact_relative_path);
    write_waiting_nav_execution_rows_for_sessions(
        &execution_path,
        final_close,
        late_close_index,
        sessions,
    );
    write_waiting_nav_cash_rows_for_sessions(&cash_path, late_close_index, sessions);
    rewrite_cash_evidence_as_v2(&cash_path, &execution_path);

    let session_windows = sessions
        .iter()
        .map(|(label, open, close)| json!({"session_label":label,"open_timestamp":open,"close_timestamp":close}))
        .collect::<Vec<_>>();
    let mut request_value = serde_json::to_value(&case.input.request).expect("seal request JSON");
    request_value["execution_artifact"]["metadata_accounting"]["reserved_rows"] =
        json!(sessions.len());
    request_value["execution_artifact"]["session_windows"] = json!(session_windows);
    request_value["cash_evidence_artifact"]["metadata_accounting"]["reserved_rows"] =
        json!(sessions.len());
    request_value["cash_evidence_artifact"]["session_windows"] = json!(session_windows);
    request_value["cash_evidence_artifact"]["evidence_schema_version"] =
        json!("cash_execution_evidence.v2");
    request_value
        .as_object_mut()
        .expect("seal request object")
        .remove("cash_open_quote_artifact");
    let references = request_value["reference_artifacts"]
        .as_array()
        .expect("reference descriptors");
    let reserved_rows = request_value["execution_artifact"]["metadata_accounting"]["reserved_rows"]
        .as_u64()
        .expect("execution reserved rows")
        + references
            .iter()
            .map(|artifact| {
                artifact["metadata_accounting"]["reserved_rows"]
                    .as_u64()
                    .expect("reference reserved rows")
            })
            .sum::<u64>();
    let reserved_bytes = request_value["execution_artifact"]["metadata_accounting"]
        ["reserved_encoded_bytes"]
        .as_u64()
        .expect("execution reserved bytes")
        + request_value["cash_evidence_artifact"]["metadata_accounting"]["reserved_encoded_bytes"]
            .as_u64()
            .expect("cash reserved bytes")
        + references
            .iter()
            .map(|artifact| {
                artifact["metadata_accounting"]["reserved_encoded_bytes"]
                    .as_u64()
                    .expect("reference reserved bytes")
            })
            .sum::<u64>();
    request_value["aggregate_metadata"]["reserved_rows"] = json!(reserved_rows);
    request_value["aggregate_metadata"]["reserved_encoded_bytes"] = json!(reserved_bytes);
    case.input.request = serde_json::from_value(request_value).expect("seven-row seal request");

    let mut draft = serde_json::to_value(&case.input.draft_manifest).expect("draft manifest JSON");
    draft["execution_stream"]["price_basis"] = json!("raw");
    draft["tables"]["execution_rows"]["row_count"] = json!(sessions.len());
    draft["tables"]["cash_execution_evidence"]["row_count"] = json!(sessions.len());
    draft["tables"]["cash_execution_evidence"]["role"] = json!("cash_execution_evidence_v2");
    v2_ordered_fields(&mut draft["tables"]["cash_execution_evidence"]["ordered_fields"]);
    draft["tables"]
        .as_object_mut()
        .expect("tables map")
        .remove("cash_open_quote_evidence");
    draft["lineage"]["source_units"]
        .as_object_mut()
        .expect("source units map")
        .remove("cash_open_quote_evidence");
    case.input.draft_manifest =
        serde_json::from_value(draft).expect("session-window draft manifest");

    for (descriptor, path) in [
        (&mut case.input.request.execution_artifact, execution_path),
        (
            case.input
                .request
                .cash_evidence_artifact
                .as_mut()
                .expect("cash evidence descriptor"),
            cash_path,
        ),
    ] {
        let mut value = serde_json::to_value(&*descriptor).expect("artifact descriptor JSON");
        update_artifact_hash(&mut value, &path);
        *descriptor = serde_json::from_value(value).expect("updated artifact descriptor");
    }
    let sealed = seal_market_data_bundle_v3_atomic_ingress(case.input)
        .expect("seven-session sealed cold-start fixture");
    let bundle = serde_json::from_slice::<MarketDataBundleV3>(
        &std::fs::read(PathBuf::from(&sealed.bundle_root).join("manifest.json"))
            .expect("sealed manifest"),
    )
    .expect("sealed seven-session bundle");
    SealedV3Fixture {
        _allocator: case._allocator,
        _output: case._output,
        bundle,
        root: sealed.bundle_root,
    }
}

fn seal_v3_waiting_nav_fixture(final_close: f64) -> SealedV3Fixture {
    seal_v3_waiting_nav_fixture_with_late_close(final_close, None)
}

fn v3_cold_sma3_request() -> EngineRequestV2 {
    let mut value = serde_json::to_value(v3_request()).expect("v3 request JSON");
    value["strategy"]["decision_plan"]["computed_fields"] = json!([{
        "name":"sma_3","op":"indicator.sma","source":"close","period":3
    }]);
    value["strategy"]["decision_plan"]["signals"]["entry"] =
        json!({"field":"sma_3","op":"gt","right":3.5});
    value["strategy"]["decision_plan"]["required_operations"] =
        json!(["calendar.every_session", "gt", "lt", "indicator.sma"]);
    value["data_requirements"]["start_date"] = json!("2024-07-01");
    value["data_requirements"]["end_date"] = json!("2024-07-10");
    value["workflow"]["window"] = json!({
        "history_start":"2024-07-01","start":"2024-07-03","end":"2024-07-10"
    });
    value["simulation"]["account"]["starting_balance"] = json!(2000.0);
    value["simulation"]["account"]["starting_balance_atoms"] = json!("200000");
    value["simulation"]["cash_quantity_capability"]["fee_model"]["fixed_fee_atoms"] = json!("0");
    value["simulation"]["cash_quantity_capability"]["fee_model"]["notional_bps"] = json!(0);
    value["simulation"]["cash_quantity_capability"]["slippage_model"]["bps"] = json!(0);
    value["request_hash"] = json!("");
    let mut request: EngineRequestV2 =
        serde_json::from_value(value).expect("typed cold SMA3 request");
    request.request_hash = request.computed_hash().expect("cold SMA3 request hash");
    request.validate().expect("cold SMA3 request contract");
    request
}

fn v3_t12_prehistory_request(history_start: &str) -> EngineRequestV2 {
    let mut value = serde_json::to_value(v3_cold_sma3_request()).expect("T12 request JSON");
    value["strategy"]["decision_plan"]["signals"]["entry"] =
        json!({"field":"close","op":"gt","right_field":"sma_3"});
    value["data_requirements"]["start_date"] = json!(history_start);
    value["data_requirements"]["end_date"] = json!("2024-01-11");
    value["data_requirements"]["evaluation_policy"] = json!({
        "contract_version":"evaluation-policy.v1",
        "start_mode":"prehistory"
    });
    value["workflow"]["window"] = json!({
        "history_start":history_start,"start":"2024-01-05","end":"2024-01-11"
    });
    value["request_hash"] = json!("");
    let mut request: EngineRequestV2 = serde_json::from_value(value).expect("typed T12 request");
    request.request_hash = request.computed_hash().expect("T12 request hash");
    request.validate().expect("T12 request contract");
    request
}

fn execute_v3(
    request: EngineRequestV2,
    fixture: SealedV3Fixture,
    output: &TempDir,
    run_id: &str,
) -> Result<Value, lo2cin4bt_core::EngineRuntimeError> {
    execute_engine_request_v3(EngineRequestExecutionV3Input {
        engine_request: request,
        market_data_bundle: fixture.bundle,
        market_data_bundle_root: fixture.root,
        artifact_output_dir: Some(output.path().to_string_lossy().into_owned()),
        artifact_run_id: Some(run_id.to_owned()),
    })
}

#[test]
fn v3_uses_prior_close_for_sizing_and_destination_open_only_for_costed_outcome() {
    let fixture = seal_v3_fixture(BASE_DESTINATION, false);
    let cash_table = fixture
        .bundle
        .tables
        .cash_execution_evidence
        .as_ref()
        .expect("sealed v2 cash sidecar");
    assert_eq!(cash_table.role, "cash_execution_evidence_v2");
    assert_eq!(
        cash_table.row_count,
        fixture.bundle.tables.execution_rows.row_count
    );
    let execution_path =
        PathBuf::from(&fixture.root).join(&fixture.bundle.tables.execution_rows.path);
    let cash_path = PathBuf::from(&fixture.root).join(&cash_table.path);
    let execution_reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(execution_path).expect("sealed execution parquet"),
    )
    .expect("execution parquet builder")
    .build()
    .expect("execution parquet reader");
    let mut execution_ids = std::collections::BTreeSet::new();
    for batch in execution_reader {
        let batch = batch.expect("execution batch");
        let ids = batch
            .column_by_name("source_row_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            execution_ids.insert(ids.value(row).to_owned());
        }
    }
    let cash_reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(cash_path).expect("sealed cash evidence parquet"),
    )
    .expect("cash evidence parquet builder")
    .build()
    .expect("cash evidence parquet reader");
    let mut cash_ids = std::collections::BTreeSet::new();
    let mut middle_open_atoms = None;
    let mut middle_close_atoms = None;
    for batch in cash_reader {
        let batch = batch.expect("cash evidence batch");
        let ids = batch
            .column_by_name("source_row_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let opens = batch
            .column_by_name("open_price_atoms")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let closes = batch
            .column_by_name("close_price_atoms")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            cash_ids.insert(ids.value(row).to_owned());
            if ids.value(row) == "sndk-20240311" {
                middle_open_atoms = Some(opens.value(row).to_owned());
                middle_close_atoms = Some(closes.value(row).to_owned());
            }
        }
    }
    assert_eq!(
        cash_ids, execution_ids,
        "v2 sidecar must have exactly the parent ID set"
    );
    assert_eq!(middle_open_atoms.as_deref(), Some("9000"));
    assert_eq!(middle_close_atoms.as_deref(), Some("10000"));
    assert!(
        fixture.bundle.tables.cash_open_quote_evidence.is_none(),
        "v3 proxy must run with no quote table"
    );
    let output = tempfile::tempdir().expect("runtime output");
    let result = execute_v3(v3_request(), fixture, &output, "cash-v3-costed-open-proxy")
        .expect("v3 proxy execution from sealed OHLC and cash sidecar");
    let ledger = result
        .get("cash_ledger_result")
        .expect("successful cash runtime must return its ledger-only result");
    assert_eq!(ledger["schema_version"], "cash_ledger_result.v1");
    assert_eq!(ledger["result_type"], "cash_ledger_only");
    assert_eq!(ledger["performance_claims"], false);
    assert!(ledger.get("final_equity").is_none());
    assert!(ledger.get("total_return").is_none());
    assert_eq!(
        ledger["artifacts"]["financial_events"]["schema_version"],
        "cash_financial_events.v1"
    );
    assert_eq!(
        ledger["artifacts"]["fill_lineage"]["schema_version"],
        "cash_fill_lineage.v1"
    );
    let runtime = &result["cash_runtime"];
    assert_eq!(runtime["execution_timing"]["mode"], "next_bar_open_proxy");
    assert_eq!(runtime["source"]["reference_close_row_id"], "sndk-20240311");
    assert_eq!(runtime["source"]["reference_close_price_atoms"], "10000");
    assert_eq!(runtime["source"]["execution_bar_row_id"], "sndk-20240703");
    assert_eq!(
        runtime["source"]["destination_open_row_id"],
        "sndk-20240703"
    );
    assert_eq!(runtime["source"]["destination_open_price_atoms"], "12000");
    assert_eq!(runtime["source"]["capacity_source_row_id"], "sndk-20240311");
    assert_eq!(runtime["sizing"]["derived_quantity_atoms"], json!(6));
    assert_eq!(runtime["order"]["fill_price_atoms"], json!(12120));
    assert!(runtime["order"]["filled_quantity"].as_i64().unwrap_or(0) > 0);
    assert!(runtime["order"]["cash_atoms"].as_i64().unwrap_or(-1) >= 0);
    assert!(runtime["financial_event_count"].as_u64().unwrap_or(0) > 0);
    assert!(
        ns(runtime["timing"]["submit_cutoff_timestamp"]
            .as_str()
            .unwrap())
            < ns(runtime["timing"]["destination_bar_open_timestamp"]
                .as_str()
                .unwrap()),
        "submit must precede the destination bar open strictly"
    );

    let artifact_path = PathBuf::from(
        runtime["artifact_path"]
            .as_str()
            .expect("published financial Parquet path"),
    );
    assert!(
        artifact_path.is_file(),
        "financial Parquet must be published"
    );
    let reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(&artifact_path).expect("financial Parquet file"),
    )
    .expect("financial Parquet reader builder")
    .build()
    .expect("financial Parquet reader");
    let mut fills = Vec::new();
    for batch in reader {
        let batch = batch.expect("financial event batch");
        let event_kinds = batch
            .column_by_name("event_kind")
            .expect("event kind column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("event kinds are UTF-8");
        let payloads = batch
            .column_by_name("canonical_payload")
            .expect("canonical payload column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("canonical payloads are UTF-8");
        for row in 0..batch.num_rows() {
            if event_kinds.value(row) == "fill" {
                fills.push(
                    serde_json::from_str::<Value>(payloads.value(row))
                        .expect("canonical fill payload"),
                );
            }
        }
    }
    assert_eq!(fills.len(), 1, "one destination Buy fill must be persisted");
    assert_eq!(fills[0]["side"], "Buy");
    let lineage_path = PathBuf::from(
        ledger["artifacts"]["fill_lineage"]["path"]
            .as_str()
            .expect("lineage artifact path"),
    );
    assert!(
        lineage_path.is_file(),
        "fill lineage must be Rust-published"
    );
    let lineage_reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(&lineage_path).expect("lineage Parquet file"),
    )
    .expect("lineage Parquet reader builder")
    .build()
    .expect("lineage Parquet reader");
    let lineage_batches = lineage_reader
        .map(|batch| batch.expect("lineage batch"))
        .collect::<Vec<_>>();
    assert_eq!(
        lineage_batches
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        1
    );
    let lineage_batch = &lineage_batches[0];
    let lineage_value = |field: &str| {
        lineage_batch
            .column_by_name(field)
            .expect("lineage field")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("lineage field is UTF-8")
            .value(0)
            .to_owned()
    };
    assert_eq!(lineage_value("fill_id"), fills[0]["fill_id"]);
    assert_eq!(lineage_value("execution_source_row_id"), "sndk-20240703");
    assert_eq!(lineage_value("destination_row_id"), "sndk-20240703");
    assert_eq!(
        lineage_value("prior_capacity_source_row_id"),
        "sndk-20240311"
    );
    assert_eq!(
        lineage_value("prior_capacity_source_identity"),
        "provider:synthetic:SNDK:volume"
    );
    assert!(
        fills[0]["event_id"]
            .as_str()
            .expect("fill event identity")
            .contains("sndk-20240703"),
        "persisted fill identity must bind to the destination execution row"
    );
    assert_eq!(
        fills[0]["effective_time_decimal"],
        ns("2024-07-03T13:30:00Z").to_string(),
        "decoded financial fill must occur at the destination bar open"
    );
    assert_eq!(
        runtime["source"]["destination_open_row_id"], "sndk-20240703",
        "runtime provenance identifies the destination parent row"
    );
    assert_eq!(
        runtime["source"]["reference_close_row_id"], "sndk-20240311",
        "runtime provenance identifies the sizing reference row"
    );
    let fill_quantity = fills[0]["quantity_decimal"]
        .as_str()
        .expect("fill quantity atoms")
        .parse::<i64>()
        .expect("integer fill quantity");
    let fill_price = fills[0]["price_decimal"]
        .as_str()
        .expect("fill price atoms")
        .parse::<i64>()
        .expect("integer fill price");
    let fill_fee = fills[0]["fee_decimal"]
        .as_str()
        .expect("fill fee atoms")
        .parse::<i64>()
        .expect("integer fill fee");
    assert_eq!(fill_price, 12120, "12000 open plus 100bps slippage");
    assert_eq!(fill_price - 12000, 120, "persisted price includes slippage");
    let ending_cash = runtime["order"]["cash_atoms"]
        .as_i64()
        .expect("ending cash atoms");
    assert_eq!(
        65000 - fill_quantity * fill_price - fill_fee,
        ending_cash,
        "decoded fill notional and fees reconcile to the cash ledger"
    );

    let artifact_manifest: Value = serde_json::from_slice(
        &std::fs::read(
            artifact_path
                .parent()
                .expect("artifact directory")
                .join("cash_financial_events.v1.manifest.json"),
        )
        .expect("financial manifest bytes"),
    )
    .expect("financial manifest JSON");
    assert_eq!(
        artifact_manifest["input_key"], runtime["source_content_hash"],
        "decoded financial output must be bound to the sealed bundle"
    );
    assert_eq!(runtime["execution_timing"]["mode"], "next_bar_open_proxy");
}

fn run_v3_success(destination: DestinationBar, run_id: &str) -> Value {
    let fixture = seal_v3_fixture(destination, false);
    let output = tempfile::tempdir().expect("runtime output");
    execute_v3(v3_request(), fixture, &output, run_id).expect("v3 proxy execution")["cash_runtime"]
        .clone()
}

#[test]
fn v3_destination_open_changes_outcome_but_not_submit_time_quantity() {
    let baseline = run_v3_success(BASE_DESTINATION, "cash-v3-open-baseline");
    let expensive_open = DestinationBar {
        open_atoms: "13000",
        open: 130.0,
        high: 140.0,
        low: 120.0,
        close: 135.0,
        volume: 1000.0,
    };
    let changed = run_v3_success(expensive_open, "cash-v3-open-mutated");

    assert_eq!(
        baseline["sizing"]["derived_quantity_atoms"],
        json!(6),
        "prior close 100 and $650 cash imply six units before destination outcome"
    );
    assert_eq!(
        changed["sizing"]["derived_quantity_atoms"], baseline["sizing"]["derived_quantity_atoms"],
        "destination open cannot flow back into submit-time sizing"
    );
    assert_eq!(baseline["source"]["reference_close_price_atoms"], "10000");
    assert_eq!(changed["source"]["reference_close_price_atoms"], "10000");
    assert_eq!(
        baseline["source"]["capacity_source_row_id"],
        "sndk-20240311"
    );
    assert_eq!(changed["source"]["capacity_source_row_id"], "sndk-20240311");
    assert_eq!(baseline["order"]["fill_price_atoms"], json!(12120));
    assert_eq!(changed["order"]["fill_price_atoms"], json!(13130));
    assert_ne!(
        baseline["order"]["cash_atoms"], changed["order"]["cash_atoms"],
        "destination open is an outcome input and changes the cash ledger"
    );
}

#[test]
fn v3_destination_high_low_close_and_volume_do_not_change_signal_sizing_capacity_or_fill() {
    let baseline = run_v3_success(BASE_DESTINATION, "cash-v3-future-fields-baseline");
    let changed_future_fields = DestinationBar {
        open_atoms: "12000",
        open: 120.0,
        high: 170.0,
        low: 115.0,
        close: 165.0,
        volume: 1_000_000.0,
    };
    let changed = run_v3_success(changed_future_fields, "cash-v3-future-fields-mutated");

    assert_eq!(
        changed["sizing"]["derived_quantity_atoms"], baseline["sizing"]["derived_quantity_atoms"],
        "destination high/low/close/volume cannot change the submit-time signal quantity"
    );
    assert_eq!(
        changed["source"]["reference_close_row_id"],
        baseline["source"]["reference_close_row_id"]
    );
    assert_eq!(
        changed["source"]["reference_close_price_atoms"],
        baseline["source"]["reference_close_price_atoms"]
    );
    assert_eq!(
        changed["source"]["capacity_source_row_id"], baseline["source"]["capacity_source_row_id"],
        "capacity must keep its prior completed row provenance"
    );
    assert_eq!(
        changed["source"]["destination_open_price_atoms"],
        baseline["source"]["destination_open_price_atoms"]
    );
    assert_eq!(
        changed["order"]["fill_price_atoms"], baseline["order"]["fill_price_atoms"],
        "only the destination open determines this mode's simulated fill price"
    );
    assert_eq!(
        changed["order"]["filled_quantity"],
        baseline["order"]["filled_quantity"]
    );
}

#[test]
fn v3_same_timestamp_submit_and_destination_open_fails_before_artifact_creation() {
    let fixture = seal_v3_fixture(BASE_DESTINATION, true);
    let output = tempfile::tempdir().expect("runtime output");
    let error = execute_v3(v3_request(), fixture, &output, "cash-v3-equal-boundary")
        .expect_err("cutoff equal to destination open must fail closed");
    assert!(matches!(
        error,
        lo2cin4bt_core::EngineRuntimeError::InvalidBundle(_)
    ));
    assert!(
        format!("{error:?}").contains("strictly precede destination bar open"),
        "expected typed equal-boundary causality rejection, received {error:?}"
    );
    let run_root = output
        .path()
        .join("cash-runtime-v230")
        .join("cash-v3-equal-boundary");
    assert!(
        !run_root.exists(),
        "causality rejection must precede artifact setup"
    );
    assert!(
        output.path().read_dir().unwrap().next().is_none(),
        "rejected boundary must publish no artifact"
    );
}

#[test]
fn v3_rejects_a_sealed_v1_single_price_sidecar() {
    let fixture = seal_v3_v1_fixture(BASE_DESTINATION, false);
    let output = tempfile::tempdir().expect("runtime output");
    let error = execute_v3(
        v3_request(),
        fixture,
        &output,
        "cash-v3-requires-dual-price",
    )
    .expect_err("cash v3 must reject a valid sealed v1 single-price sidecar");
    assert!(matches!(
        error,
        lo2cin4bt_core::EngineRuntimeError::InvalidBundle(_)
    ));
    assert!(
        format!("{error:?}")
            .contains("cash_quantity_execution.v3 requires cash_execution_evidence_v2"),
        "v3 should fail specifically on missing dual-price role; received {error:?}"
    );
}

#[test]
fn v3_r02_partial_ioc_commits_fill_cancel_and_marked_nav_oracle() {
    let fixture = seal_v3_r02_partial_ioc_fixture();
    let cash_table = fixture
        .bundle
        .tables
        .cash_execution_evidence
        .as_ref()
        .expect("sealed v2 cash capacity sidecar");
    let cash_path = PathBuf::from(&fixture.root).join(&cash_table.path);
    let cash_reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(cash_path).expect("sealed cash evidence Parquet"),
    )
    .expect("cash evidence reader")
    .build()
    .expect("cash evidence batches");
    let mut destination_capacity = None;
    for batch in cash_reader {
        let batch = batch.expect("cash evidence batch");
        let ids = batch
            .column_by_name("source_row_id")
            .expect("cash source row IDs")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("UTF-8 source row IDs");
        let capacities = batch
            .column_by_name("capacity_atoms")
            .expect("prior capacity atoms")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("exact capacity strings");
        for row in 0..batch.num_rows() {
            if ids.value(row) == "sndk-20240703" {
                destination_capacity = Some(capacities.value(row).to_owned());
            }
        }
    }
    assert_eq!(destination_capacity.as_deref(), Some("10"));
    let output = tempfile::tempdir().expect("runtime output");
    let result = execute_v3(
        r02_partial_ioc_request(),
        fixture,
        &output,
        "cash-v3-r02-partial-ioc",
    )
    .expect("R02 partial IOC must complete through cash v3 runtime");
    let runtime = &result["cash_runtime"];
    let ledger = &result["cash_ledger_result"];
    let valuation = &result["cash_valuation_result"];
    let request_id = ledger["request_id"].as_str().expect("request ID");
    let order_id = format!("{request_id}::cash-entry");
    let matching_id = format!("{request_id}::match::sndk-20240703");

    assert_eq!(runtime["sizing"]["reference_price_atoms"], 10_000);
    assert_eq!(runtime["sizing"]["derived_quantity_atoms"], 10);
    assert_eq!(runtime["source"]["destination_open_price_atoms"], "11000");
    assert_eq!(runtime["order"]["accepted_quantity"], 10);
    assert_eq!(runtime["order"]["filled_quantity"], 9);
    assert_eq!(runtime["order"]["canceled_quantity"], 1);
    assert_eq!(runtime["order"]["remaining_quantity"], 0);
    assert_eq!(runtime["order"]["fill_price_atoms"], 11_000);
    assert_eq!(runtime["order"]["cash_atoms"], 1_000);
    assert_eq!(runtime["financial_event_count"], 7);
    assert_eq!(ledger["cash_atoms"], "1000");
    assert_eq!(ledger["position_quantity_atoms"], "9");
    assert_eq!(ledger["performance_claims"], false);

    let artifact_path = PathBuf::from(
        runtime["artifact_path"]
            .as_str()
            .expect("published financial event artifact"),
    );
    let reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(&artifact_path).expect("financial Parquet"),
    )
    .expect("financial Parquet reader")
    .build()
    .expect("financial record batches");
    let mut rows = std::collections::BTreeMap::<String, Vec<Value>>::new();
    let mut ids = std::collections::BTreeSet::new();
    for batch in reader {
        let batch = batch.expect("financial event batch");
        let event_ids = batch
            .column_by_name("stable_event_id")
            .expect("stable event IDs")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("UTF-8 event IDs");
        let kinds = batch
            .column_by_name("event_kind")
            .expect("event kinds")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("UTF-8 event kinds");
        let payloads = batch
            .column_by_name("canonical_payload")
            .expect("canonical payloads")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("UTF-8 canonical payloads");
        for row in 0..batch.num_rows() {
            let id = event_ids.value(row).to_owned();
            assert!(ids.insert(id.clone()), "financial event IDs are unique");
            let payload =
                serde_json::from_str::<Value>(payloads.value(row)).expect("canonical event JSON");
            assert_eq!(payload["event_id"], id);
            rows.entry(kinds.value(row).to_owned())
                .or_default()
                .push(payload);
        }
    }
    assert_eq!(
        rows.keys()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>(),
        [
            "accepted_order",
            "cancel_acknowledged",
            "cancel_requested",
            "fill",
            "mark",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect()
    );
    assert_eq!(rows["accepted_order"].len(), 1);
    assert_eq!(rows["fill"].len(), 1);
    assert_eq!(rows["cancel_requested"].len(), 1);
    assert_eq!(rows["cancel_acknowledged"].len(), 1);
    assert_eq!(rows["mark"].len(), 3);

    let accepted = &rows["accepted_order"][0];
    assert_eq!(accepted["event_id"], format!("{order_id}::submit"));
    assert_eq!(accepted["order_id"], order_id);
    assert_eq!(accepted["quantity_decimal"], "10");
    assert_eq!(accepted["price_decimal"], "0");
    assert_eq!(accepted["fee_decimal"], "0");
    let fill = &rows["fill"][0];
    assert_eq!(
        fill["event_id"],
        format!("{matching_id}::fill::{order_id}::0")
    );
    assert_eq!(fill["fill_id"], fill["event_id"]);
    assert_eq!(fill["order_id"], accepted["order_id"]);
    assert_eq!(fill["quantity_decimal"], "9");
    assert_eq!(fill["price_decimal"], "11000");
    assert_eq!(fill["fee_decimal"], "0");
    assert_eq!(
        rows["cancel_requested"][0]["event_id"],
        format!("{matching_id}::cancel-request::0")
    );
    assert_eq!(
        rows["cancel_acknowledged"][0]["event_id"],
        format!("{matching_id}::cancel-ack::0")
    );
    assert_eq!(rows["mark"][0]["price_decimal"], "10000");
    assert!(rows["mark"][1..]
        .iter()
        .all(|mark| mark["price_decimal"] == "12000"));
    assert_ne!(rows["mark"][0]["price_decimal"], fill["price_decimal"]);

    let artifact_manifest: Value = serde_json::from_slice(
        &std::fs::read(
            artifact_path
                .parent()
                .expect("artifact directory")
                .join("cash_financial_events.v1.manifest.json"),
        )
        .expect("financial artifact manifest"),
    )
    .expect("financial artifact manifest JSON");
    let artifact_hash = file_hash_for_descriptor(&artifact_path);
    assert_eq!(artifact_manifest["row_count"], 7);
    assert_eq!(artifact_manifest["artifact_file_sha256"], artifact_hash);
    assert_eq!(runtime["artifact_file_sha256"], artifact_hash);
    assert_eq!(runtime["artifact_identity"]["row_count"], 7);

    assert_eq!(valuation["nav_status"], "available");
    assert_eq!(valuation["observed_mark_count"], "3");
    assert_eq!(valuation["final_nav_atoms"], "109000");
    let series_path = PathBuf::from(
        valuation["artifacts"]["valuation_series"]["path"]
            .as_str()
            .expect("valuation series path"),
    );
    let series_reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(series_path).expect("valuation series Parquet"),
    )
    .expect("valuation series reader")
    .build()
    .expect("valuation series batches");
    let mut series_count = 0;
    for batch in series_reader {
        let batch = batch.expect("valuation series batch");
        let column = |name: &str| {
            batch
                .column_by_name(name)
                .expect("valuation field")
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("exact valuation atoms")
        };
        for row in 0..batch.num_rows() {
            series_count += 1;
            if series_count == 1 {
                assert_eq!(column("cash_atoms").value(row), "100000");
                assert_eq!(column("position_quantity_atoms").value(row), "0");
                assert_eq!(column("mark_price_atoms").value(row), "10000");
                assert_eq!(column("nav_atoms").value(row), "100000");
            } else {
                assert_eq!(column("cash_atoms").value(row), "1000");
                assert_eq!(column("position_quantity_atoms").value(row), "9");
                assert_eq!(column("mark_price_atoms").value(row), "12000");
                assert_eq!(column("nav_atoms").value(row), "109000");
            }
        }
    }
    assert_eq!(series_count, 3);

    // Nine shares marked at 120 plus 10 cash, from a 1,000 opening balance.
    // Verify performance on the validated NAV projection.
    let metrics = &result["cash_performance"]["metrics"];
    assert_eq!(metrics["Metrics_kernel"], "rust_cash_nav_performance.v1");
    assert_eq!(metrics["Fill_count"], 1);
    approx::assert_abs_diff_eq!(
        metrics["Total_return"].as_f64().unwrap(),
        0.09,
        epsilon = 1e-12
    );
    assert_eq!(metrics["Max_drawdown"].as_f64().unwrap(), 0.0);
}

#[test]
fn v3_emits_post_fill_nav_from_sealed_raw_close_marks_without_liquidating() {
    let fixture = seal_v3_fixture(BASE_DESTINATION, false);
    let output = tempfile::tempdir().expect("runtime output");
    let result = execute_v3(v3_request(), fixture, &output, "cash-v3-mark-nav")
        .expect("cash runtime should emit NAV from valid sealed close marks");
    let runtime = &result["cash_runtime"];
    let ledger = &result["cash_ledger_result"];
    let valuation_result = &result["cash_valuation_result"];

    assert_eq!(
        valuation_result["schema_version"],
        "cash_valuation_result.v1"
    );
    assert_eq!(valuation_result["result_type"], "cash_valuation");
    assert_eq!(valuation_result["candidate_id"], ledger["candidate_id"]);
    assert_eq!(valuation_result["request_id"], ledger["request_id"]);
    assert_eq!(valuation_result["request_hash"], ledger["request_hash"]);
    assert_eq!(
        valuation_result["source_bundle_id"],
        ledger["source_bundle_id"]
    );
    assert_eq!(
        valuation_result["source_content_hash"],
        ledger["source_content_hash"]
    );
    assert_eq!(valuation_result["nav_status"], "available");
    assert_eq!(valuation_result["series_complete"], true);
    assert_eq!(valuation_result["performance_claims"], false);
    assert_eq!(valuation_result["total_return_status"], "unavailable");
    assert_eq!(valuation_result["terminal_liquidation"], false);
    assert_eq!(valuation_result["observed_mark_count"], "3");
    assert_eq!(
        valuation_result["artifacts"]["valuation_series"]["schema_version"],
        "cash_valuation_series.v1"
    );
    let valuation_series_path = PathBuf::from(
        valuation_result["artifacts"]["valuation_series"]["path"]
            .as_str()
            .expect("valuation series path"),
    );
    let valuation_manifest_path = PathBuf::from(
        valuation_result["artifacts"]["valuation_series"]["manifest_path"]
            .as_str()
            .expect("valuation manifest path"),
    );
    let valuation_manifest: Value = serde_json::from_slice(
        &std::fs::read(&valuation_manifest_path).expect("valuation manifest"),
    )
    .expect("valuation manifest JSON");
    assert_eq!(
        valuation_manifest["schema_version"],
        "cash_valuation_series.v1"
    );
    assert_eq!(
        valuation_manifest["run_id"],
        runtime["artifact_identity"]["run_id"]
    );
    assert_eq!(valuation_manifest["candidate_id"], ledger["candidate_id"]);
    assert_eq!(valuation_manifest["request_id"], ledger["request_id"]);
    assert_eq!(
        valuation_manifest["source_bundle_id"],
        ledger["source_bundle_id"]
    );
    assert_eq!(
        valuation_manifest["source_content_hash"],
        ledger["source_content_hash"]
    );
    assert_eq!(valuation_manifest["row_count"], 3);
    assert_eq!(
        valuation_manifest["artifact_file_sha256"],
        file_hash_for_descriptor(&valuation_series_path)
    );

    let snapshots = runtime["valuation"]["snapshots"]
        .as_array()
        .expect("cash runtime must return valuation snapshots");
    assert_eq!(runtime["valuation"]["status"], "available");
    assert_eq!(runtime["valuation"]["model"], "sealed_raw_bar_close_r1");
    assert_eq!(
        snapshots.len(),
        3,
        "every scored session gets one sealed-close mark"
    );
    assert_eq!(
        ledger["performance_claims"], false,
        "this core gate does not publish performance claims"
    );

    let request_id = ledger["request_id"].as_str().expect("request id");
    let artifact_path = PathBuf::from(
        runtime["artifact_path"]
            .as_str()
            .expect("financial event artifact path"),
    );
    let artifact_reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(&artifact_path).expect("financial event artifact"),
    )
    .expect("financial artifact reader builder")
    .build()
    .expect("financial artifact reader");
    let mut event_ids = std::collections::BTreeSet::new();
    let mut fill_atoms = None;
    let mut mark_events = std::collections::BTreeMap::new();
    for batch in artifact_reader {
        let batch = batch.expect("financial event batch");
        let ids = batch
            .column_by_name("stable_event_id")
            .expect("stable event IDs")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("stable event IDs are UTF-8");
        let kinds = batch
            .column_by_name("event_kind")
            .expect("event kinds")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("event kinds are UTF-8");
        let payloads = batch
            .column_by_name("canonical_payload")
            .expect("canonical financial events")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("canonical financial events are UTF-8");
        for row in 0..batch.num_rows() {
            let event_id = ids.value(row).to_owned();
            assert!(
                event_ids.insert(event_id.clone()),
                "event IDs must be unique"
            );
            let payload: Value = serde_json::from_str(payloads.value(row))
                .expect("canonical financial event payload");
            assert_eq!(payload["event_id"], event_id);
            match kinds.value(row) {
                "fill" => {
                    fill_atoms = Some((
                        payload["quantity_decimal"]
                            .as_str()
                            .unwrap()
                            .parse::<i64>()
                            .expect("fill quantity atoms"),
                        payload["price_decimal"]
                            .as_str()
                            .unwrap()
                            .parse::<i64>()
                            .expect("fill price atoms"),
                        payload["fee_decimal"]
                            .as_str()
                            .unwrap()
                            .parse::<i64>()
                            .expect("fill fee atoms"),
                    ));
                }
                "mark" => {
                    mark_events.insert(
                        event_id,
                        payload["price_decimal"]
                            .as_str()
                            .unwrap()
                            .parse::<i64>()
                            .expect("mark price atoms"),
                    );
                }
                _ => {}
            }
        }
    }
    let (quantity_atoms, fill_price_atoms, fill_fee_atoms) =
        fill_atoms.expect("one real fill event");
    let expected_cash_atoms = 65_000 - quantity_atoms * fill_price_atoms - fill_fee_atoms;
    assert_eq!(
        ledger["cash_atoms"]
            .as_str()
            .unwrap()
            .parse::<i64>()
            .unwrap(),
        expected_cash_atoms
    );
    assert_eq!(
        ledger["position_quantity_atoms"]
            .as_str()
            .unwrap()
            .parse::<i64>()
            .unwrap(),
        quantity_atoms
    );
    assert_eq!(
        mark_events.len(),
        3,
        "each NAV snapshot must have its matching persisted mark"
    );
    assert_eq!(snapshots[0]["source_row_id"], "sndk-20240311");
    assert_eq!(snapshots[0]["cash_atoms"], "65000");
    assert_eq!(snapshots[0]["position_quantity_atoms"], "0");
    assert_eq!(snapshots[0]["market_value_atoms"], "0");
    assert_eq!(snapshots[0]["equity_atoms"], "65000");

    for (index, (source_row_id, expected_event_time, expected_available_time)) in [
        (
            "sndk-20240703",
            ns("2024-07-03T17:00:00Z"),
            ns("2024-07-03T17:00:01Z"),
        ),
        (
            "sndk-20240705",
            ns("2024-07-05T20:00:00Z"),
            ns("2024-07-05T20:00:01Z"),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let row = &snapshots[index + 1];
        let expected_event_id = format!(
            "{}::valuation_mark:{}:{}",
            request_id,
            source_row_id.len(),
            source_row_id
        );
        assert_eq!(row["source_row_id"], source_row_id);
        assert_eq!(row["source_event_time_ns"], expected_event_time);
        assert_eq!(row["available_time_ns"], expected_available_time);
        assert!(expected_available_time > ns("2024-07-03T13:30:00Z"));
        assert_eq!(row["event_id"], expected_event_id);
        assert!(event_ids.contains(&expected_event_id));
        let mark_price_atoms = mark_events[&expected_event_id];
        assert_eq!(
            row["mark_price_atoms"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap(),
            mark_price_atoms
        );
        let expected_market_value_atoms = quantity_atoms * mark_price_atoms;
        assert_eq!(
            row["cash_atoms"].as_str().unwrap().parse::<i64>().unwrap(),
            expected_cash_atoms
        );
        assert_eq!(
            row["position_quantity_atoms"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap(),
            quantity_atoms
        );
        assert_eq!(
            row["market_value_atoms"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap(),
            expected_market_value_atoms
        );
        assert_eq!(
            row["equity_atoms"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap(),
            expected_cash_atoms + expected_market_value_atoms,
            "NAV must equal cash plus marked market value in exact money atoms"
        );
    }
    assert_eq!(runtime["valuation"]["open_position"], true);
    assert_eq!(runtime["valuation"]["terminal_liquidation"], false);

    let series_reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(&valuation_series_path).expect("valuation series parquet"),
    )
    .expect("valuation series reader builder")
    .build()
    .expect("valuation series reader");
    let mut series_rows = Vec::new();
    for batch in series_reader {
        let batch = batch.expect("valuation series batch");
        let column = |name: &str| {
            batch
                .column_by_name(name)
                .expect("valuation series column")
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("exact valuation strings")
        };
        let ids = column("stable_mark_event_id");
        let sources = column("source_row_id");
        let source_identities = column("source_identity");
        let marks = column("mark_price_atoms");
        let cash = column("cash_atoms");
        let quantity = column("position_quantity_atoms");
        let basis = column("position_basis_atoms");
        let fee_pool = column("entry_fee_pool_atoms");
        let market_value = column("market_value_atoms");
        let unrealized = column("unrealized_atoms");
        let nav = column("nav_atoms");
        for row in 0..batch.num_rows() {
            assert!(!ids.value(row).is_empty());
            assert!(!sources.value(row).is_empty());
            assert!(!source_identities.value(row).is_empty());
            let mark = marks.value(row).parse::<i64>().unwrap();
            let cash = cash.value(row).parse::<i64>().unwrap();
            let quantity = quantity.value(row).parse::<i64>().unwrap();
            let basis = basis.value(row).parse::<i64>().unwrap();
            let fee_pool = fee_pool.value(row).parse::<i64>().unwrap();
            let market_value = market_value.value(row).parse::<i64>().unwrap();
            let unrealized = unrealized.value(row).parse::<i64>().unwrap();
            let nav = nav.value(row).parse::<i64>().unwrap();
            assert_eq!(quantity * mark, market_value);
            assert_eq!(market_value - (basis + fee_pool), unrealized);
            assert_eq!(cash + market_value, nav);
            series_rows.push((
                sources.value(row).to_owned(),
                ids.value(row).to_owned(),
                marks.value(row).to_owned(),
                nav,
            ));
        }
    }
    assert_eq!(series_rows.len(), 3);
    for (index, snapshot) in snapshots.iter().enumerate() {
        assert_eq!(series_rows[index].0, snapshot["source_row_id"]);
        assert_eq!(series_rows[index].1, snapshot["event_id"]);
        assert_eq!(series_rows[index].2, snapshot["mark_price_atoms"]);
        assert_eq!(series_rows[index].3.to_string(), snapshot["equity_atoms"]);
    }
}

#[test]
fn v3_cold_sma3_materializes_flat_waiting_nav_for_all_five_scored_sessions() {
    let fixture = seal_v3_waiting_nav_fixture(5.0);
    let output = tempfile::tempdir().expect("runtime output");
    let result = execute_v3(
        v3_cold_sma3_request(),
        fixture,
        &output,
        "cash-v3-cold-sma3-waiting-nav-red",
    )
    .expect("sealed cold SMA3 cash runtime should produce scored NAV rows");

    let valuation = &result["cash_valuation_result"];
    assert_eq!(valuation["window_start"], "2024-07-03");
    assert_eq!(valuation["window_end"], "2024-07-10");
    assert_eq!(valuation["expected_mark_count"], "5");
    assert_eq!(valuation["observed_mark_count"], "5");
    assert_eq!(valuation["series_complete"], true);

    let snapshots = result["cash_runtime"]["valuation"]["snapshots"]
        .as_array()
        .expect("valuation snapshots");
    assert_eq!(snapshots.len(), 5);
    let expected_sources = [
        "sndk-2024-07-03",
        "sndk-2024-07-05",
        "sndk-2024-07-08",
        "sndk-2024-07-09",
        "sndk-2024-07-10",
    ];
    for (snapshot, source) in snapshots.iter().zip(expected_sources) {
        assert_eq!(snapshot["source_row_id"], source);
    }
    assert!(snapshots[..3].iter().all(|row| {
        row["cash_atoms"] == "200000"
            && row["position_quantity_atoms"] == "0"
            && row["equity_atoms"] == "200000"
    }));
    assert_eq!(snapshots[2]["mark_price_atoms"], "500");
    assert!(
        snapshots[3]["position_quantity_atoms"]
            .as_str()
            .unwrap()
            .parse::<i64>()
            .unwrap()
            > 0
    );
    assert_eq!(snapshots[3]["mark_price_atoms"], "600");
    assert_eq!(snapshots[4]["mark_price_atoms"], "500");

    let runtime = &result["cash_runtime"];
    assert_eq!(runtime["financial_event_count"], 7);
    let request_id = result["cash_ledger_result"]["request_id"].as_str().unwrap();
    let order_id = format!("{request_id}::cash-entry");
    let financial_path = PathBuf::from(runtime["artifact_path"].as_str().unwrap());
    let reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(&financial_path).expect("financial events artifact"),
    )
    .expect("financial events reader builder")
    .build()
    .expect("financial events reader");
    let mut kinds = std::collections::BTreeMap::<String, Vec<Value>>::new();
    let mut event_order = Vec::<(String, Value)>::new();
    for batch in reader {
        let batch = batch.expect("financial event batch");
        let event_kinds = batch
            .column_by_name("event_kind")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let payloads = batch
            .column_by_name("canonical_payload")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            let kind = event_kinds.value(row).to_owned();
            let payload: Value =
                serde_json::from_str(payloads.value(row)).expect("canonical event payload");
            kinds.entry(kind.clone()).or_default().push(payload.clone());
            event_order.push((kind, payload));
        }
    }
    assert_eq!(kinds["accepted_order"].len(), 1);
    assert_eq!(kinds["fill"].len(), 1);
    assert_eq!(kinds["mark"].len(), 5);
    assert_eq!(kinds["accepted_order"][0]["order_id"], order_id);
    assert_eq!(kinds["fill"][0]["order_id"], order_id);
    assert_eq!(kinds["fill"][0]["price_decimal"], "475");
    assert_eq!(kinds["mark"][2]["price_decimal"], "500");
    assert_eq!(kinds["mark"][3]["price_decimal"], "600");
    assert_ne!(
        kinds["mark"][3]["price_decimal"],
        kinds["fill"][0]["price_decimal"]
    );
    let signal_mark_id = format!(
        "{request_id}::valuation_mark:{}:sndk-2024-07-08",
        "sndk-2024-07-08".len()
    );
    let accepted = &kinds["accepted_order"][0];
    let signal_mark = event_order
        .iter()
        .find(|(_, payload)| payload["event_id"] == signal_mark_id)
        .unwrap()
        .1
        .clone();
    assert_eq!(
        accepted["effective_time_decimal"],
        signal_mark["effective_time_decimal"]
    );
    assert!(
        accepted["sequence_decimal"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            < signal_mark["sequence_decimal"]
                .as_str()
                .unwrap()
                .parse::<u64>()
                .unwrap()
    );
    assert!(
        kinds["fill"][0]["effective_time_decimal"]
            .as_str()
            .unwrap()
            .parse::<i64>()
            .unwrap()
            > signal_mark["effective_time_decimal"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap()
    );

    let financial_manifest: Value = serde_json::from_slice(
        &std::fs::read(
            financial_path
                .parent()
                .unwrap()
                .join("cash_financial_events.v1.manifest.json"),
        )
        .expect("financial artifact manifest"),
    )
    .expect("financial manifest JSON");
    assert_eq!(financial_manifest["row_count"], 7);
    let financial_hash = file_hash_for_descriptor(&financial_path);
    assert_eq!(financial_manifest["artifact_file_sha256"], financial_hash);
    assert_eq!(runtime["artifact_file_sha256"], financial_hash);

    let series_path = PathBuf::from(
        result["cash_valuation_result"]["artifacts"]["valuation_series"]["path"]
            .as_str()
            .unwrap(),
    );
    let series_reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(&series_path).expect("valuation series artifact"),
    )
    .expect("valuation series reader builder")
    .build()
    .expect("valuation series reader");
    let mut series_rows = 0;
    for batch in series_reader {
        series_rows += batch.expect("valuation series batch").num_rows();
    }
    assert_eq!(series_rows, 5);
    let series_manifest: Value = serde_json::from_slice(
        &std::fs::read(
            series_path
                .parent()
                .unwrap()
                .join("cash_valuation_series.v1.manifest.json"),
        )
        .expect("valuation series manifest"),
    )
    .expect("valuation series manifest JSON");
    assert_eq!(series_manifest["row_count"], 5);
    assert_eq!(
        result["cash_valuation_result"]["artifacts"]["valuation_series"]["sha256"],
        file_hash_for_descriptor(&series_path)
    );
}

#[test]
fn v3_t12_prehistory_uses_history_for_sma3_but_scores_from_jan5() {
    let fixture = seal_v3_waiting_nav_fixture_for_sessions(8.0, None, &t12_prehistory_sessions());
    let output = tempfile::tempdir().expect("runtime output");
    let result = execute_v3(
        v3_t12_prehistory_request("2024-01-02"),
        fixture,
        &output,
        "cash-v3-t12-prehistory-ready",
    )
    .expect("three sealed seed sessions should make the Jan5 SMA3 decision ready");

    let valuation = &result["cash_valuation_result"];
    assert_eq!(valuation["window_start"], "2024-01-05");
    assert_eq!(valuation["window_end"], "2024-01-11");
    assert_eq!(valuation["expected_mark_count"], "5");
    assert_eq!(valuation["observed_mark_count"], "5");
    assert_eq!(valuation["series_complete"], true);
    let snapshots = result["cash_runtime"]["valuation"]["snapshots"]
        .as_array()
        .expect("scored valuation rows");
    assert_eq!(
        snapshots
            .iter()
            .map(|row| row["source_row_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "sndk-2024-01-05",
            "sndk-2024-01-08",
            "sndk-2024-01-09",
            "sndk-2024-01-10",
            "sndk-2024-01-11",
        ]
    );

    let runtime = &result["cash_runtime"];
    let financial_path = PathBuf::from(runtime["artifact_path"].as_str().unwrap());
    let reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(&financial_path).expect("financial events artifact"),
    )
    .expect("financial events reader builder")
    .build()
    .expect("financial events reader");
    let mut event_kinds = Vec::new();
    let mut event_times = std::collections::BTreeMap::<String, String>::new();
    let mut all_event_times = Vec::new();
    for batch in reader {
        let batch = batch.expect("financial event batch");
        let kinds = batch
            .column_by_name("event_kind")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let payloads = batch
            .column_by_name("canonical_payload")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            let kind = kinds.value(row).to_owned();
            let payload: Value = serde_json::from_str(payloads.value(row)).unwrap();
            all_event_times.push(
                payload["effective_time_decimal"]
                    .as_str()
                    .unwrap()
                    .parse::<i64>()
                    .unwrap(),
            );
            event_times.insert(
                kind.clone(),
                payload["effective_time_decimal"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            );
            event_kinds.push(kind);
        }
    }
    assert_eq!(
        runtime["financial_event_count"].as_u64(),
        Some(event_kinds.len() as u64)
    );
    let financial_manifest: Value = serde_json::from_slice(
        &std::fs::read(
            financial_path
                .parent()
                .unwrap()
                .join("cash_financial_events.v1.manifest.json"),
        )
        .expect("T12 financial artifact manifest"),
    )
    .expect("T12 financial manifest JSON");
    assert_eq!(
        financial_manifest["row_count"].as_u64(),
        Some(event_kinds.len() as u64)
    );
    assert_eq!(
        event_kinds
            .iter()
            .filter(|kind| *kind == "accepted_order")
            .count(),
        1
    );
    assert_eq!(event_kinds.iter().filter(|kind| *kind == "fill").count(), 1);
    assert_eq!(event_kinds.iter().filter(|kind| *kind == "mark").count(), 5);
    assert!(all_event_times
        .iter()
        .all(|time| *time >= ns("2024-01-05T14:30:00Z")));
    assert!(event_times["accepted_order"].parse::<i64>().unwrap() >= ns("2024-01-05T21:00:00Z"));
    assert!(
        event_times["fill"].parse::<i64>().unwrap()
            > event_times["accepted_order"].parse::<i64>().unwrap()
    );
    assert_eq!(
        event_times["fill"].parse::<i64>().unwrap(),
        ns("2024-01-08T14:30:00Z")
    );
}

#[test]
fn v3_t12_prehistory_rejects_insufficient_seed_at_first_scored_row() {
    let fixture = seal_v3_waiting_nav_fixture_for_sessions(7.0, None, &t12_prehistory_sessions());
    let output = tempfile::tempdir().expect("runtime output");
    let error = execute_v3(
        v3_t12_prehistory_request("2024-01-04"),
        fixture,
        &output,
        "cash-v3-t12-prehistory-insufficient",
    )
    .expect_err("one retained seed session must not make the Jan5 SMA3 ready");
    match error {
        lo2cin4bt_core::EngineRuntimeError::UnsupportedProfile(message) => {
            assert!(
                message.contains("prehistory_dependency_not_ready"),
                "{message}"
            );
            assert!(message.contains("root=entry"), "{message}");
            assert!(message.contains("field=sma_3"), "{message}");
            assert!(message.contains("decision_row=1"), "{message}");
        }
        other => panic!("expected strict readiness rejection, got {other:?}"),
    }
}

#[test]
fn v3_waiting_nav_future_close_cannot_rewrite_earlier_score_rows_or_fill() {
    let output = tempfile::tempdir().expect("runtime output");
    let baseline = execute_v3(
        v3_cold_sma3_request(),
        seal_v3_waiting_nav_fixture(5.0),
        &output,
        "cash-v3-cold-sma3-no-lookahead-a",
    )
    .expect("baseline sealed run");
    let changed_future = execute_v3(
        v3_cold_sma3_request(),
        seal_v3_waiting_nav_fixture(8.0),
        &output,
        "cash-v3-cold-sma3-no-lookahead-b",
    )
    .expect("changed final-close sealed run");

    let baseline_rows = baseline["cash_runtime"]["valuation"]["snapshots"]
        .as_array()
        .expect("baseline valuation rows");
    let changed_rows = changed_future["cash_runtime"]["valuation"]["snapshots"]
        .as_array()
        .expect("changed valuation rows");
    assert_eq!(baseline_rows.len(), 5);
    assert_eq!(changed_rows.len(), 5);
    for index in 0..4 {
        for field in [
            "source_row_id",
            "mark_price_atoms",
            "cash_atoms",
            "position_quantity_atoms",
            "equity_atoms",
        ] {
            assert_eq!(
                baseline_rows[index][field], changed_rows[index][field],
                "row {index} field {field}"
            );
        }
    }
    assert_eq!(
        baseline_rows[4]["source_row_id"],
        changed_rows[4]["source_row_id"]
    );
    assert_ne!(
        baseline_rows[4]["mark_price_atoms"],
        changed_rows[4]["mark_price_atoms"]
    );
    assert_eq!(
        baseline["cash_runtime"]["valuation"]["fill_event_id"],
        changed_future["cash_runtime"]["valuation"]["fill_event_id"]
    );
    assert_eq!(
        baseline["cash_runtime"]["valuation"]["fill_price_atoms"],
        changed_future["cash_runtime"]["valuation"]["fill_price_atoms"]
    );
    assert_eq!(
        baseline["cash_runtime"]["valuation"]["fill_quantity_atoms"],
        changed_future["cash_runtime"]["valuation"]["fill_quantity_atoms"]
    );
}

#[test]
fn v3_waiting_nav_rejects_a_close_available_after_the_next_session_open() {
    let fixture = seal_v3_waiting_nav_fixture_with_late_close(5.0, Some(3));
    let output = tempfile::tempdir().expect("runtime output");
    let result = execute_v3(
        v3_cold_sma3_request(),
        fixture,
        &output,
        "cash-v3-cold-sma3-late-close",
    )
    .expect("late close should fail closed as unavailable NAV");

    assert_eq!(result["cash_valuation_result"]["series_complete"], false);
    assert_eq!(result["cash_valuation_result"]["expected_mark_count"], "5");
    assert_eq!(result["cash_valuation_result"]["observed_mark_count"], "1");
    assert_eq!(
        result["cash_valuation_result"]["final_nav_atoms"],
        Value::Null
    );
}

#[test]
fn v3_close_mark_changes_nav_without_rewriting_the_fill_or_cash_ledger() {
    let baseline = run_v3_success(BASE_DESTINATION, "cash-v3-nav-close-baseline");
    let replay = run_v3_success(BASE_DESTINATION, "cash-v3-nav-close-replay");
    let changed_destination = DestinationBar {
        close: 130.0,
        ..BASE_DESTINATION
    };
    let changed = run_v3_success(changed_destination, "cash-v3-nav-close-changed");
    let base_runtime = &baseline;
    let replay_runtime = &replay;
    let changed_runtime = &changed;

    assert_eq!(base_runtime["order"], changed_runtime["order"]);
    assert_eq!(base_runtime["order"], replay_runtime["order"]);
    assert_eq!(
        base_runtime["financial_digest"],
        replay_runtime["financial_digest"]
    );
    assert_eq!(base_runtime["valuation"], replay_runtime["valuation"]);
    assert_eq!(
        base_runtime["order"]["cash_atoms"],
        changed_runtime["order"]["cash_atoms"]
    );
    assert_eq!(
        base_runtime["order"]["filled_quantity"],
        changed_runtime["order"]["filled_quantity"]
    );

    let base_mark = &base_runtime["valuation"]["snapshots"][1];
    let changed_mark = &changed_runtime["valuation"]["snapshots"][1];
    assert_eq!(base_mark["source_row_id"], "sndk-20240703");
    assert_eq!(changed_mark["source_row_id"], "sndk-20240703");
    assert_eq!(base_mark["mark_price_atoms"], "12500");
    assert_eq!(changed_mark["mark_price_atoms"], "13000");
    assert_ne!(base_mark["equity_atoms"], changed_mark["equity_atoms"]);

    let cash = changed_mark["cash_atoms"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let quantity = changed_mark["position_quantity_atoms"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let mark = changed_mark["mark_price_atoms"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    assert_eq!(
        changed_mark["equity_atoms"]
            .as_str()
            .unwrap()
            .parse::<i64>()
            .unwrap(),
        cash + quantity * mark,
        "changed close must pass the independent exact-atom NAV identity"
    );
}

#[test]
fn v3_unusable_final_mark_returns_unavailable_without_terminal_sell() {
    let fixture = seal_v3_fixture_with_overflowing_final_close(BASE_DESTINATION);
    let output = tempfile::tempdir().expect("runtime output");
    let result = execute_v3(
        v3_request(),
        fixture,
        &output,
        "cash-v3-overflow-final-mark",
    )
    .expect("cash fill should survive an unusable final valuation mark");
    let runtime = &result["cash_runtime"];
    let ledger = &result["cash_ledger_result"];

    assert_eq!(ledger["status"], "filled");
    assert_eq!(ledger["performance_claims"], false);
    assert!(
        ledger["position_quantity_atoms"]
            .as_str()
            .unwrap()
            .parse::<i64>()
            .unwrap()
            > 0,
        "the initial buy fill must remain open"
    );
    assert_eq!(runtime["valuation"]["status"], "unavailable");
    assert_eq!(result["cash_valuation_result"]["nav_status"], "unavailable");
    assert_eq!(result["cash_valuation_result"]["series_complete"], false);
    assert_eq!(
        result["cash_valuation_result"]["final_nav_atoms"],
        Value::Null
    );
    assert_eq!(result["cash_valuation_result"]["performance_claims"], false);
    assert_eq!(
        result["cash_valuation_result"]["total_return_status"],
        "unavailable"
    );
    assert_eq!(
        runtime["valuation"]["unavailable_reason"],
        "mark_precision_or_overflow"
    );
    assert_eq!(runtime["valuation"]["open_position"], true);
    assert_eq!(runtime["valuation"]["terminal_liquidation"], false);
    let snapshots = runtime["valuation"]["snapshots"]
        .as_array()
        .expect("available prefix NAV rows");
    assert_eq!(
        snapshots.len(),
        2,
        "the unavailable final mark cannot become NAV"
    );
    assert_eq!(snapshots[0]["source_row_id"], "sndk-20240311");
    assert_eq!(snapshots[1]["source_row_id"], "sndk-20240703");
    assert!(
        snapshots
            .iter()
            .all(|row| row["source_row_id"] != "sndk-20240705"),
        "there must be no usable NAV row for the overflowing final close"
    );

    let artifact_path = PathBuf::from(runtime["artifact_path"].as_str().unwrap());
    let artifact_reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(artifact_path).expect("financial event artifact"),
    )
    .expect("financial artifact reader builder")
    .build()
    .expect("financial artifact reader");
    let mut fill_count = 0;
    let mut sell_fill_count = 0;
    for batch in artifact_reader {
        let batch = batch.expect("financial event batch");
        let kinds = batch
            .column_by_name("event_kind")
            .expect("event kinds")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("event kinds are UTF-8");
        let payloads = batch
            .column_by_name("canonical_payload")
            .expect("canonical financial events")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("canonical financial events are UTF-8");
        for row in 0..batch.num_rows() {
            if kinds.value(row) == "fill" {
                fill_count += 1;
                let payload: Value = serde_json::from_str(payloads.value(row))
                    .expect("canonical fill event payload");
                if payload["side"] == "Sell" {
                    sell_fill_count += 1;
                }
            }
        }
    }
    assert_eq!(fill_count, 1, "only the original buy fill is persisted");
    assert_eq!(
        sell_fill_count, 0,
        "unusable NAV must not synthesize a terminal sell"
    );
}

#[test]
fn v3_no_entry_publishes_verified_marks_and_no_trades_for_all_scored_sessions() {
    let fixture = seal_v3_waiting_nav_fixture(5.0);
    let output = tempfile::tempdir().expect("runtime output");
    let mut value = serde_json::to_value(v3_cold_sma3_request()).expect("cold request JSON");
    value["strategy"]["decision_plan"]["signals"]["entry"]["right"] = json!(9999.0);
    value["request_hash"] = json!("");
    let mut request: EngineRequestV2 = serde_json::from_value(value).expect("no-entry request");
    request.request_hash = request.computed_hash().expect("no-entry request hash");
    request
        .validate()
        .expect("valid nonzero-target no-entry request");

    let result = execute_v3(request, fixture, &output, "cash-v3-no-entry-flat-score-nav")
        .expect("a complete sealed score window with no entry should return flat NAV");

    let ledger = &result["cash_ledger_result"];
    assert_eq!(ledger["status"], "no_trade");
    assert_eq!(ledger["cash_atoms"], "200000");
    assert_eq!(ledger["position_quantity_atoms"], "0");
    assert_eq!(ledger["position_basis_atoms"], "0");
    let artifacts = &ledger["artifacts"];
    assert_eq!(artifacts["financial_events"]["row_count"], 5);
    assert_eq!(artifacts["fill_lineage"]["row_count"], 0);
    assert_eq!(artifacts["execution_projection"]["row_count"], 0);
    let journal = Path::new(artifacts["financial_events"]["path"].as_str().unwrap());
    assert_eq!(artifacts["financial_events"]["sha256"], file_hash_for_descriptor(journal));
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(journal).unwrap())
        .unwrap().build().unwrap();
    let mut mark_count = 0;
    for batch in reader {
        let batch = batch.unwrap();
        let kinds = batch.column_by_name("event_kind").unwrap()
            .as_any().downcast_ref::<StringArray>().unwrap();
        for row in 0..batch.num_rows() {
            assert_eq!(kinds.value(row), "mark");
            mark_count += 1;
        }
    }
    assert_eq!(mark_count, 5);
    assert_eq!(result["cash_native_validation"]["status"], "valid");
    assert_eq!(result["cash_runtime"]["financial_event_count"], 5);
    assert_eq!(result["cash_runtime"]["reason"], "no_entry_signal");

    let valuation = &result["cash_valuation_result"];
    assert_eq!(valuation["nav_status"], "available");
    assert_eq!(valuation["series_complete"], true);
    assert_eq!(valuation["expected_mark_count"], "5");
    assert_eq!(valuation["observed_mark_count"], "5");
    assert_eq!(valuation["window_start"], "2024-07-03");
    assert_eq!(valuation["window_end"], "2024-07-10");
    assert_eq!(valuation["final_nav_atoms"], "200000");
    assert_eq!(valuation["terminal_position_open"], false);
    assert_eq!(valuation["performance_claims"], false);
    assert_eq!(valuation["total_return_status"], "unavailable");
    let expected_sources = [
        "sndk-2024-07-03",
        "sndk-2024-07-05",
        "sndk-2024-07-08",
        "sndk-2024-07-09",
        "sndk-2024-07-10",
    ];
    let snapshots = result["cash_runtime"]["valuation"]["snapshots"]
        .as_array()
        .expect("flat cash snapshots");
    assert_eq!(snapshots.len(), expected_sources.len());
    let expected_marks = ["300", "400", "500", "600", "500"];
    let request_id = ledger["request_id"].as_str().expect("ledger request ID");
    for ((snapshot, expected_source), expected_mark) in
        snapshots.iter().zip(expected_sources).zip(expected_marks)
    {
        let expected_event_id = format!(
            "{request_id}::valuation_mark:{}:{expected_source}",
            expected_source.len()
        );
        assert_eq!(snapshot["event_id"], expected_event_id);
        assert_eq!(snapshot["source_row_id"], expected_source);
        assert_eq!(snapshot["mark_price_atoms"], expected_mark);
        assert_eq!(snapshot["cash_atoms"], "200000");
        assert_eq!(snapshot["position_quantity_atoms"], "0");
        assert_eq!(snapshot["market_value_atoms"], "0");
        assert_eq!(snapshot["unrealized_atoms"], "0");
        assert_eq!(snapshot["equity_atoms"], "200000");
    }
    assert_eq!(snapshots[0]["source_row_id"], "sndk-2024-07-03");

    let series = &valuation["artifacts"]["valuation_series"];
    assert_eq!(series["schema_version"], "cash_valuation_series.v1");
    assert_eq!(series["row_count"], "5");
    let series_path = PathBuf::from(series["path"].as_str().expect("series path"));
    let manifest_path = PathBuf::from(
        series["manifest_path"]
            .as_str()
            .expect("series manifest path"),
    );
    assert_eq!(series["sha256"], file_hash_for_descriptor(&series_path));
    let manifest: Value =
        serde_json::from_slice(&std::fs::read(&manifest_path).expect("valuation manifest bytes"))
            .expect("valuation manifest JSON");
    assert_eq!(manifest["row_count"], 5);
    assert_eq!(manifest["expected_mark_count"], 5);
    assert_eq!(manifest["artifact_file_sha256"], series["sha256"]);
    assert_eq!(
        series["manifest_sha256"],
        file_hash_for_descriptor(&manifest_path)
    );
    let reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(&series_path).expect("valuation series bytes"),
    )
    .expect("valuation series reader builder")
    .build()
    .expect("valuation series reader");
    let mut row_count = 0;
    for batch in reader {
        let batch = batch.expect("valuation series batch");
        let values = [
            "cash_atoms",
            "position_quantity_atoms",
            "position_basis_atoms",
            "entry_fee_pool_atoms",
            "market_value_atoms",
            "unrealized_atoms",
            "nav_atoms",
        ]
        .into_iter()
        .map(|name| {
            batch
                .column_by_name(name)
                .expect("valuation accounting field")
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("string atom field")
        })
        .collect::<Vec<_>>();
        for row in 0..batch.num_rows() {
            assert_eq!(values[0].value(row), "200000");
            for value in &values[1..6] {
                assert_eq!(value.value(row), "0");
            }
            assert_eq!(values[6].value(row), "200000");
            row_count += 1;
        }
    }
    assert_eq!(row_count, 5);
}

#[test]
fn v3_no_entry_late_close_rejects_full_financial_publication() {
    let fixture = seal_v3_waiting_nav_fixture_with_late_close(5.0, Some(3));
    let output = tempfile::tempdir().expect("runtime output");
    let mut value = serde_json::to_value(v3_cold_sma3_request()).expect("cold request JSON");
    value["strategy"]["decision_plan"]["signals"]["entry"]["right"] = json!(9999.0);
    value["request_hash"] = json!("");
    let mut request: EngineRequestV2 = serde_json::from_value(value).expect("no-entry request");
    request.request_hash = request.computed_hash().expect("no-entry request hash");
    request.validate().expect("valid no-entry request");

    let run = "cash-v3-no-entry-reject-incomplete-full";
    let result = execute_v3(request, fixture, &output, run).unwrap_err();
    assert!(format!("{result:?}").contains("cash no-entry full result requires complete sealed valuation"));
    assert!(!output.path().join("cash-runtime-v230").join(run)
        .join("published").join("cash_financial_events.v1.parquet").exists());
}

#[path = "v230_cash_calendar_same_session.rs"]
mod v230_cash_calendar_same_session;
