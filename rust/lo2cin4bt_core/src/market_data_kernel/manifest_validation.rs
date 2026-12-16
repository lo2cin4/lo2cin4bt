use super::*;

#[derive(Deserialize)]
struct SourceCalendarRegistration {
    independent: bool,
    timezone: String,
    versions: Vec<String>,
}

fn validate_registered_source_schedule(calendar: &CalendarSpec) -> Result<(), String> {
    static REGISTRY: std::sync::OnceLock<Result<BTreeMap<String, SourceCalendarRegistration>, String>> =
        std::sync::OnceLock::new();
    let registry = REGISTRY.get_or_init(|| {
        serde_json::from_str(include_str!("../../../../runtime_contracts/calendar_registry.json"))
            .map_err(|error| format!("source calendar registry is invalid: {error}"))
    }).as_ref().map_err(|error| error.clone())?;
    let accepted = registry.get(&calendar.calendar_id).is_some_and(|entry| {
        entry.independent
            && entry.timezone == calendar.timezone
            && entry.versions.contains(&calendar.rules_version)
    });
    if !accepted {
        return Err(format!(
            "previous_source_session requires a registered independent source schedule: {} ({})",
            calendar.calendar_id, calendar.rules_version
        ));
    }
    Ok(())
}

pub(super) fn validate_manifest_contract(manifest: &MarketDataBundleV3) -> Result<(), String> {
    if let Some(desc) = &manifest.execution_stream.account_inputs {
        if manifest.execution_stream.market_type != Some(crate::binance_market_data_ingress::BinanceMarket::UsdtPerpetual)
            || manifest.execution_stream.provider_id != "binance" || manifest.tables.cash_execution_evidence.is_some() {
            return Err("account_inputs requires perpetual execution without cash evidence".into());
        }
        crate::perpetual_account_data::validate_descriptor(desc)?;
    }
    let manifest_value = serde_json::to_value(manifest).map_err(|error| error.to_string())?;
    validate_text_limits(&manifest_value, "market_data_bundle")?;
    let mut manifest_nodes = 0usize;
    validate_container_limits(&manifest_value, "market_data_bundle", &mut manifest_nodes)?;
    let tables = flattened_tables(manifest);
    if manifest.reference_streams.len() > MAX_REFERENCE_STREAMS || tables.len() > MAX_TABLES {
        return Err("MarketDataBundle v3 exceeds stream/table resource limits".to_string());
    }
    for table in &tables {
        if table.ordered_fields.is_empty()
            || table.ordered_fields.len() > MAX_FIELDS_PER_TABLE
            || table.row_count > MAX_ROWS_PER_TABLE
        {
            return Err(format!(
                "table {} exceeds field/row resource limits",
                table.table_id
            ));
        }
        validate_ordered_fields(table)?;
    }
    if manifest.schema_version != MARKET_DATA_BUNDLE_V3_SCHEMA_VERSION
        || manifest.contract_id != MARKET_DATA_BUNDLE_V3_CONTRACT_ID
        || manifest.ingress_contract != "market_data_ingress_batch.v1"
    {
        return Err("MarketDataBundle v3 schema identity is invalid".to_string());
    }
    let seal = &manifest.seal;
    if seal.state != "sealed"
        || seal.descriptor_version != "market_data_bundle_seal_descriptor.v1"
        || seal.canonicalization != "rfc8785-jcs"
        || seal.unicode_policy != "reject_non_nfc"
        || seal.hash_algorithm != "sha256"
        || !is_lower_hex_64(&seal.content_hash)
    {
        return Err("MarketDataBundle v3 seal contract is invalid".to_string());
    }
    if manifest.bundle_id != format!("mdbv3-sha256-{}", seal.content_hash) {
        return Err("MarketDataBundle v3 bundle_id is invalid".to_string());
    }
    if !manifest.lineage.finalized
        || manifest.compatibility_policy != "reject_v2_without_fallback"
        || manifest.aggregation_policy.engine != "shared_rust_bar_aggregation"
        || manifest.aggregation_policy.direct_source != "preserve_declared_bar"
        || manifest.aggregation_policy.derived_source != "aggregate_only_when_declared"
    {
        return Err("MarketDataBundle v3 policy contract is invalid".to_string());
    }
    if manifest.quality.missing != "fail"
        || manifest.quality.duplicate != "fail"
        || manifest.quality.out_of_order != "fail"
        || manifest.quality.non_finite != "fail"
        || manifest.quality.ohlcv != "fail_outside_tolerance"
        || manifest.quality.carry != "forbidden_unless_explicitly_declared"
    {
        return Err("MarketDataBundle v3 quality policy is not strict".to_string());
    }
    validate_mapping_policy(&manifest.mapping_derivation_policy)?;
    validate_bar_spec(&manifest.execution_stream.bar_spec)?;
    if !is_identifier(&manifest.execution_stream.stream_id)
        || manifest.execution_stream.provider_id.trim().is_empty()
        || manifest.execution_stream.connector_id.trim().is_empty()
        || manifest.execution_stream.calendar_id.trim().is_empty()
        || manifest.execution_stream.timezone.trim().is_empty()
    {
        return Err("execution stream identifiers are invalid".to_string());
    }
    if manifest.execution_stream.symbols.is_empty()
        || manifest.execution_stream.symbols.len() > MAX_CONTAINER_ITEMS
        || manifest
            .execution_stream
            .symbols
            .iter()
            .any(|symbol| symbol.is_empty())
        || manifest
            .execution_stream
            .symbols
            .iter()
            .collect::<BTreeSet<_>>()
            .len()
            != manifest.execution_stream.symbols.len()
    {
        return Err("execution symbols must be non-empty and unique".to_string());
    }
    if manifest.execution_stream.role != "execution"
        || manifest.execution_stream.table != "execution_rows"
        || manifest.tables.execution_rows.table_id != "execution_rows"
        || manifest.tables.execution_rows.role != "execution_rows"
        || manifest.lineage.execution.source_hash
            != manifest.tables.execution_rows.logical_rows_hash
        || manifest.lineage.execution.connector_id != manifest.execution_stream.connector_id
    {
        return Err("MarketDataBundle v3 execution lineage is inconsistent".to_string());
    }
    if let Some(table) = &manifest.tables.cash_execution_evidence {
        if table.table_id != "cash_execution_evidence"
            || !matches!(
                table.role.as_str(),
                "cash_execution_evidence" | "cash_execution_evidence_v2" | "cash_execution_evidence_v3"
            )
        {
            return Err("cash execution evidence table identity is inconsistent".to_string());
        }
    }
    if let Some(table) = &manifest.tables.cash_open_quote_evidence {
        if table.table_id != "cash_open_quote_evidence"
            || table.role != "cash_open_quote_evidence_v1"
        {
            return Err("cash open quote evidence table identity is inconsistent".to_string());
        }
        if manifest.tables.cash_execution_evidence.is_none() {
            return Err("cash open quote evidence requires cash execution evidence".to_string());
        }
        if table.row_count == 0 {
            return Err("cash open quote evidence must contain at least one row".to_string());
        }
    }
    if let Some(table) = &manifest.tables.stock_basis_action_evidence {
        if table.table_id != "stock_basis_action_evidence" || !matches!(table.role.as_str(),"stock_basis_action_evidence_v1"|"stock_basis_action_evidence_v2") || table.row_count < manifest.tables.execution_rows.row_count || manifest.tables.cash_execution_evidence.is_none() {
            return Err("stock basis table identity/parent binding is inconsistent".into());
        }
        if let Some(policy) = table.stock_price_basis_policy.as_ref()
            .filter(|p| super::stock_receipts::historical(p))
        {
            let stream = &manifest.execution_stream;
            let receipts = super::stock_receipts::receipts(policy)?;
            if stream.provider_id != "yfinance"
                || policy["basis_tail"]["timezone"] != stream.timezone
                || !receipts.iter().map(|r| r["symbol"].as_str()).eq(stream.symbols.iter().map(|s| Some(s.as_str())))
                || (super::stock_share_units::restores(policy)
                    && manifest.tables.cash_execution_evidence.as_ref()
                        .and_then(|t| t.stock_price_basis_policy.as_ref()) != Some(policy))
            {
                return Err("Historical stock receipts differ from the sealed execution stream".into());
            }
        }
    }
    validate_stream_calendar(
        &manifest.execution_stream.calendar_id,
        &manifest.execution_stream.timezone,
        &manifest.execution_stream.session_window_table,
        &manifest.calendars,
    )?;

    let mut features = BTreeSet::new();
    for stream in &manifest.reference_streams {
        if !is_identifier(&stream.feature_id)
            || stream.connector_id.trim().is_empty()
            || stream.calendar_id.trim().is_empty()
            || stream.timezone.trim().is_empty()
        {
            return Err("reference stream identifiers are invalid".to_string());
        }
        validate_bar_spec(&stream.bar_spec)?;
        validate_reference_source(&stream.source)?;
        validate_availability_source(
            &stream.source,
            &stream.availability_identity,
            &stream.bar_spec,
        )?;
        validate_external_feature_identity(stream, &manifest.execution_stream)?;
        if !features.insert(stream.feature_id.clone()) {
            return Err(format!(
                "duplicate reference feature_id: {}",
                stream.feature_id
            ));
        }
        if stream.table != stream.feature_id
            || stream.event_time_field != "event_timestamp"
            || stream.available_time_field != "available_timestamp"
            || stream.source_row_id_field != "source_row_id"
        {
            return Err(format!(
                "reference stream {} binding is invalid",
                stream.feature_id
            ));
        }
        validate_stream_calendar(
            &stream.calendar_id,
            &stream.timezone,
            &stream.session_window_table,
            &manifest.calendars,
        )?;
        if stream.feature_identity.alignment.uses_previous_source_session() {
            let calendar = manifest.calendars.get(&stream.calendar_id)
                .ok_or("previous_source_session source calendar is missing")?;
            validate_registered_source_schedule(calendar)?;
        }
        let table = manifest
            .tables
            .reference_rows
            .get(&stream.feature_id)
            .ok_or_else(|| format!("reference table {} is missing", stream.feature_id))?;
        let lineage = manifest
            .lineage
            .references
            .get(&stream.feature_id)
            .ok_or_else(|| format!("reference lineage {} is missing", stream.feature_id))?;
        let expected_availability_model = format!(
            "{}:{}:{}",
            stream.availability_identity.model(),
            stream.availability_identity.lag(),
            stream.availability_identity.identity_component()
        );
        if table.table_id != format!("reference_rows.{}", stream.feature_id)
            || table.role != "reference_rows"
            || table.logical_rows_hash != lineage.source_hash
            || stream.connector_id != lineage.connector_id
            || lineage.availability_model != expected_availability_model
        {
            return Err(format!(
                "reference lineage {} is inconsistent",
                stream.feature_id
            ));
        }
    }
    let table_features: BTreeSet<_> = manifest.tables.reference_rows.keys().cloned().collect();
    let lineage_features: BTreeSet<_> = manifest.lineage.references.keys().cloned().collect();
    if features != table_features || features != lineage_features {
        return Err("reference stream, table and lineage keys must match exactly".to_string());
    }
    if features.is_empty() != manifest.tables.eligibility_mapping.is_none() {
        return Err(
            "reference streams and eligibility mapping presence are inconsistent".to_string(),
        );
    }
    let has_asof_feature = manifest.reference_streams.iter().any(|stream| {
        matches!(
            stream.feature_identity.alignment.policy_version,
            crate::engine_request::ExternalFeatureAlignmentPolicyV1::AsofAvailableV1
        )
    });
    let expected_mapping_policy = if has_asof_feature {
        "cross_market_session_eligibility.v2"
    } else {
        "cross_market_session_eligibility.v1"
    };
    if manifest.mapping_derivation_policy.policy_id != expected_mapping_policy {
        return Err(format!(
            "mapping policy {} does not match feature alignment policy {}",
            manifest.mapping_derivation_policy.policy_id, expected_mapping_policy
        ));
    }
    if manifest.mapping_derivation_policy.destination_calendar_id
        != manifest.execution_stream.calendar_id
    {
        return Err("mapping destination calendar must equal execution calendar".to_string());
    }
    let calendar_keys: BTreeSet<_> = manifest.calendars.keys().cloned().collect();
    let session_keys: BTreeSet<_> = manifest.tables.session_windows.keys().cloned().collect();
    if calendar_keys != session_keys {
        return Err("calendar and session-window keys must match exactly".to_string());
    }
    for (calendar_id, calendar) in &manifest.calendars {
        let table = manifest.tables.session_windows.get(calendar_id).unwrap();
        if calendar_id == "XBSP" {
            validate_registered_source_schedule(calendar)?;
        }
        if calendar_id.trim().is_empty()
            || calendar.calendar_id.trim().is_empty()
            || calendar.timezone.trim().is_empty()
            || calendar.rules_version.trim().is_empty()
            || calendar.calendar_id != *calendar_id
            || calendar.session_window_table != *calendar_id
            || calendar.logical_rows_hash != table.logical_rows_hash
            || table.table_id != format!("session_windows.{calendar_id}")
            || table.role != "session_windows"
        {
            return Err(format!("calendar {calendar_id} lineage is inconsistent"));
        }
    }
    let table_ids: BTreeSet<_> = flattened_tables(manifest)
        .into_iter()
        .map(|table| table.table_id.clone())
        .collect();
    let source_unit_ids: BTreeSet<_> = manifest.lineage.source_units.keys().cloned().collect();
    if table_ids != source_unit_ids {
        return Err("source-unit lineage must cover every table exactly".to_string());
    }
    for table in flattened_tables(manifest) {
        if table.transport != "parquet"
            || table.logical_rows_hash_algorithm != LOGICAL_ROW_HASH_ALGORITHM
            || !is_lower_hex_64(&table.logical_rows_hash)
        {
            return Err(format!("table {} identity is invalid", table.table_id));
        }
        let units = manifest.lineage.source_units.get(&table.table_id).unwrap();
        if units.len() != 1
            || units[0].ordinal != 1
            || units[0].unit_id.trim().is_empty()
            || units[0].logical_rows_hash != table.logical_rows_hash
            || (table.role == "eligibility_mapping"
                && (units[0].kind != "derived_table"
                    || units[0].unit_id != manifest.mapping_derivation_policy.policy_id))
            || (table.role != "eligibility_mapping"
                && !matches!(units[0].kind.as_str(), "file_chunk" | "source_page"))
        {
            return Err(format!(
                "table {} source-unit lineage is invalid",
                table.table_id
            ));
        }
    }
    Ok(())
}

pub(super) fn validate_mapping_policy(policy: &MappingDerivationPolicy) -> Result<(), String> {
    let is_v1 = policy.policy_id == "cross_market_session_eligibility.v1";
    let is_v2 = policy.policy_id == "cross_market_session_eligibility.v2";
    if !(is_v1 || is_v2)
        || policy.source_calendar_field != "reference_stream.calendar_id"
        || ((is_v1 && policy.session_relation != "same_official_session_label")
            || (is_v2 && policy.session_relation != "latest_available_at_destination_cutoff"))
        || policy.order_cutoff.basis != "destination_open_minus"
        || policy.order_cutoff.offset != "PT1S"
        || policy.order_cutoff.available_time_comparison != "less_than_or_equal"
        || policy.missing_destination_session != "skip_no_carry"
        || policy.freshness.basis != "destination_session_open_minus_selected_available_time"
        || policy.freshness.max_age_field != "reference_stream.availability_identity.max_age"
        || policy.freshness.comparison != "less_than_or_equal"
        || policy.freshness.applies_after != "order_cutoff_selection"
        || policy.freshness.stale_reason != "stale_by_max_age"
        || policy.freshness.stale_value_policy != "null_no_carry"
        || policy.selection_tie_break
            != [
                "available_timestamp_desc",
                "event_timestamp_desc",
                "source_row_id_asc",
            ]
        || policy.reason_enum
            != [
                "eligible_available_by_cutoff",
                "destination_session_missing",
                "available_after_cutoff",
                "stale_by_max_age",
            ]
        || policy.reference_fields
            != BTreeMap::from([
                (
                    "available_time".to_string(),
                    "available_timestamp".to_string(),
                ),
                ("event_time".to_string(), "event_timestamp".to_string()),
                ("feature_id".to_string(), "feature_id".to_string()),
                (
                    "session_label".to_string(),
                    "source_session_label".to_string(),
                ),
                ("source_row_id".to_string(), "source_row_id".to_string()),
            ])
        || policy.session_fields
            != BTreeMap::from([
                ("calendar_id".to_string(), "calendar_id".to_string()),
                ("open_time".to_string(), "open_timestamp".to_string()),
                ("session_label".to_string(), "session_label".to_string()),
            ])
    {
        return Err("cross-market eligibility policy is invalid".to_string());
    }
    Ok(())
}

pub(super) fn validate_bar_spec(spec: &BarSpec) -> Result<(), String> {
    if spec.aggregation != "time"
        || spec.step == 0
        || !matches!(
            spec.unit.as_str(),
            "minute" | "hour" | "day" | "week" | "month" | "session"
        )
        || spec.price_type != "last"
        || !matches!(spec.partial_final_bar_policy.as_str(), "emit" | "omit")
    {
        return Err("bar_spec contract is invalid".to_string());
    }
    Ok(())
}

pub(super) fn validate_reference_source(source: &ReferenceSource) -> Result<(), String> {
    let valid = match source {
        ReferenceSource::ProviderBars {
            provider_id,
            symbol,
        } => !provider_id.trim().is_empty() && !symbol.trim().is_empty(),
        ReferenceSource::LocalFile {
            path,
            event_time_column,
            available_time_column,
        } => {
            !path.trim().is_empty()
                && !event_time_column.trim().is_empty()
                && !available_time_column.trim().is_empty()
        }
    };
    if valid {
        Ok(())
    } else {
        Err("reference source contract is invalid".to_string())
    }
}

pub(super) fn validate_external_feature_identity(
    stream: &ReferenceStream,
    execution: &ExecutionStream,
) -> Result<(), String> {
    let identity = &stream.feature_identity;
    if identity.schema_version != "external_feature_time.v1"
        || identity.contract_id != "lo2cin4bt.external_feature_time.v1"
        || identity.feature_id != stream.feature_id
        || identity.field.trim().is_empty()
        || identity.bar_spec != stream.bar_spec
        || identity.calendar_id != stream.calendar_id
        || identity.timezone != stream.timezone
        || identity.availability != stream.availability_identity
    {
        return Err(format!(
            "reference feature identity {} is inconsistent",
            stream.feature_id
        ));
    }

    let source_matches = match (&stream.source, &identity.source) {
        (
            ReferenceSource::ProviderBars {
                provider_id,
                symbol,
            },
            ExternalFeatureSourceIdentity::ProviderBars {
                provider_id: identity_provider,
                symbol: identity_symbol,
                window,
            },
        ) => {
            let start = DateTime::parse_from_rfc3339(&window.start);
            let end = DateTime::parse_from_rfc3339(&window.end_exclusive);
            provider_id == identity_provider
                && symbol == identity_symbol
                && start
                    .ok()
                    .zip(end.ok())
                    .is_some_and(|(start, end)| start < end)
        }
        (
            ReferenceSource::LocalFile {
                path,
                event_time_column,
                available_time_column,
            },
            ExternalFeatureSourceIdentity::LocalFile {
                path: identity_path,
                event_time_column: identity_event_time,
                available_time_column: identity_available_time,
            },
        ) => {
            path == identity_path
                && event_time_column == identity_event_time
                && available_time_column == identity_available_time
        }
        _ => false,
    };
    if !source_matches {
        return Err(format!(
            "reference feature source identity {} is inconsistent",
            stream.feature_id
        ));
    }

    let alignment = &identity.alignment;
    let cutoff = &alignment.order_cutoff;
    let alignment_policy_valid = match alignment.policy_version {
        crate::engine_request::ExternalFeatureAlignmentPolicyV1::LegacyStrict => {
            alignment.session_relation == "same_official_session_label"
                && alignment.carry_policy == "forbidden"
        }
        crate::engine_request::ExternalFeatureAlignmentPolicyV1::AsofAvailableV1 => {
            alignment.valid_asof_selection()
        }
    };
    if alignment.destination_execution_stream_id != execution.stream_id
        || alignment.destination_calendar_id != execution.calendar_id
        || alignment.destination_timezone != execution.timezone
        || !alignment_policy_valid
        || cutoff.model != "explicit_utc_timestamp_evidence"
        || cutoff.timestamp_field != "order_cutoff_timestamp"
        || cutoff.destination_open_field != "destination_open_timestamp"
        || cutoff.comparison != EXTERNAL_FEATURE_ORDER_CUTOFF_COMPARISON
        || alignment.close_action != "pre_scheduled_destination_session_close"
        || alignment.missing_destination_close != "fail_run"
    {
        return Err(format!(
            "reference feature alignment identity {} is invalid",
            stream.feature_id
        ));
    }

    let replay = &identity.validator_replay;
    let expected_evidence = [
        "source_row_id",
        "value",
        "event_timestamp",
        "available_timestamp",
        "source_session_label",
        "destination_session_label",
        "order_cutoff_timestamp",
        "destination_open_timestamp",
        "scheduled_close_timestamp",
    ];
    if replay.source != "raw_market_data_bundle_v3_tables"
        || replay.policy != "non_circular_recompute"
        || replay.evidence_fields.len() != expected_evidence.len()
        || replay
            .evidence_fields
            .iter()
            .zip(expected_evidence)
            .any(|(actual, expected)| actual != expected)
    {
        return Err(format!(
            "reference validator replay identity {} is invalid",
            stream.feature_id
        ));
    }
    Ok(())
}

pub(super) fn validate_availability_source(
    source: &ReferenceSource,
    availability: &AvailabilityIdentity,
    bar_spec: &BarSpec,
) -> Result<(), String> {
    let common_fields_valid = match availability {
        AvailabilityIdentity::ProviderSessionClosePlusAssumedLag {
            lag_semantics,
            event_time_field,
            available_time_field,
            ..
        }
        | AvailabilityIdentity::ProviderBarClosePlusAssumedLag {
            lag_semantics,
            event_time_field,
            available_time_field,
            ..
        }
        | AvailabilityIdentity::ExplicitColumn {
            lag_semantics,
            event_time_field,
            available_time_field,
            ..
        } => {
            !lag_semantics.is_empty()
                && event_time_field == "event_timestamp"
                && available_time_field == "available_timestamp"
        }
    };
    let compatible = match (source, availability) {
        (
            ReferenceSource::ProviderBars { .. },
            AvailabilityIdentity::ProviderSessionClosePlusAssumedLag {
                lag,
                lag_semantics,
                identity_component,
                ..
            },
        )
        | (
            ReferenceSource::ProviderBars { .. },
            AvailabilityIdentity::ProviderBarClosePlusAssumedLag {
                lag,
                lag_semantics,
                identity_component,
                ..
            },
        ) => {
            parse_pt_seconds_ns(lag).is_ok()
                && lag_semantics == "fixture_assumption_not_historical_provider_fact"
                && is_identifier(identity_component)
        }
        (
            ReferenceSource::LocalFile { .. },
            AvailabilityIdentity::ExplicitColumn {
                lag,
                lag_semantics,
                identity_component,
                ..
            },
        ) => {
            lag == "PT0S"
                && lag_semantics == "not_applicable_explicit_column"
                && identity_component == "explicit_available_time"
        }
        _ => false,
    };
    if !common_fields_valid || !compatible {
        return Err("reference source/availability contract is invalid".to_string());
    }
    match availability {
        AvailabilityIdentity::ProviderBarClosePlusAssumedLag { .. }
            if !matches!(bar_spec.unit.as_str(), "minute" | "hour") =>
        {
            return Err(
                "provider bar-close availability requires a minute or hour bar_spec".to_string(),
            );
        }
        AvailabilityIdentity::ProviderSessionClosePlusAssumedLag { .. }
            if matches!(bar_spec.unit.as_str(), "minute" | "hour") =>
        {
            return Err(
                "provider session-close availability cannot label minute or hour bars".to_string(),
            );
        }
        _ => {}
    }
    parse_external_feature_max_age_ns(availability.max_age())
        .map(|_| ())
        .map_err(str::to_string)
}

pub(super) fn is_identifier(value: &str) -> bool {
    let mut bytes = value.bytes();
    matches!(bytes.next(), Some(b'a'..=b'z'))
        && bytes.all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_'))
}

pub(crate) type TableFieldContract = (&'static str, &'static str, bool, &'static str);

pub(crate) fn table_behavior_fields(role: &str) -> Option<&'static [TableFieldContract]> {
    Some(match role {
        "execution_rows" => &[
            ("source_row_id", "utf8", false, "row_identity"),
            ("execution_stream_id", "utf8", false, "stream_identity"),
            ("symbol", "utf8", false, "instrument_identity"),
            ("session_label", "utf8", false, "official_session_label"),
            ("event_timestamp", "timestamp_ns_utc", false, "event_time"),
            (
                "available_timestamp",
                "timestamp_ns_utc",
                false,
                "available_time",
            ),
            ("open", "float64", false, "open_price"),
            ("high", "float64", false, "high_price"),
            ("low", "float64", false, "low_price"),
            ("close", "float64", false, "close_price"),
            ("volume", "float64", false, "volume"),
        ],
        "reference_rows" => &[
            ("feature_id", "utf8", false, "feature_identity"),
            ("symbol", "utf8", false, "instrument_identity"),
            ("value", "float64", false, "feature_value"),
            ("event_timestamp", "timestamp_ns_utc", false, "event_time"),
            (
                "available_timestamp",
                "timestamp_ns_utc",
                false,
                "available_time",
            ),
            (
                "source_session_label",
                "utf8",
                false,
                "official_session_label",
            ),
            ("source_row_id", "utf8", false, "row_identity"),
        ],
        "session_windows" => &[
            ("calendar_id", "utf8", false, "calendar_identity"),
            ("session_label", "utf8", false, "official_session_label"),
            ("open_timestamp", "timestamp_ns_utc", false, "session_open"),
            (
                "close_timestamp",
                "timestamp_ns_utc",
                false,
                "session_close",
            ),
            ("session_kind", "utf8", false, "session_kind"),
        ],
        "eligibility_mapping" => &[
            ("feature_id", "utf8", false, "feature_identity"),
            ("source_row_id", "utf8", false, "row_identity"),
            (
                "source_session_label",
                "utf8",
                false,
                "source_session_label",
            ),
            (
                "destination_session_label",
                "utf8",
                true,
                "destination_session_label",
            ),
            (
                "order_cutoff_timestamp",
                "timestamp_ns_utc",
                true,
                "order_cutoff",
            ),
            (
                "destination_open_timestamp",
                "timestamp_ns_utc",
                true,
                "destination_open",
            ),
            (
                "selected_event_timestamp",
                "timestamp_ns_utc",
                false,
                "selected_event_time",
            ),
            (
                "selected_available_timestamp",
                "timestamp_ns_utc",
                false,
                "selected_available_time",
            ),
            ("eligible", "bool", false, "eligibility"),
            ("reason", "utf8", false, "eligibility_reason"),
        ],
        "cash_execution_evidence" => &[
            ("source_row_id", "utf8", false, "execution_row_identity"),
            ("stream_id", "utf8", false, "execution_stream_identity"),
            ("symbol", "utf8", false, "instrument_identity"),
            ("instrument_id", "utf8", false, "instrument_identity"),
            ("event_timestamp", "timestamp_ns_utc", false, "event_time"),
            (
                "available_timestamp",
                "timestamp_ns_utc",
                false,
                "available_time",
            ),
            (
                "external_execution_sequence",
                "int64",
                false,
                "execution_sequence",
            ),
            ("session_label", "utf8", false, "session_identity"),
            ("raw_price_atoms", "utf8", false, "raw_tradable_price_atoms"),
            ("price_scale", "int64", false, "price_scale"),
            ("price_increment", "int64", false, "price_increment"),
            ("price_field", "utf8", false, "raw_price_field"),
            (
                "raw_price_source_identity",
                "utf8",
                false,
                "raw_price_source",
            ),
            ("price_basis", "utf8", false, "price_basis"),
            (
                "corporate_action_status",
                "utf8",
                false,
                "corporate_action_status",
            ),
            (
                "capacity_atoms",
                "utf8",
                false,
                "prior_completed_capacity_atoms",
            ),
            ("quantity_scale", "int64", false, "quantity_scale"),
            ("quantity_increment", "int64", false, "quantity_increment"),
            (
                "capacity_completed_at",
                "timestamp_ns_utc",
                false,
                "capacity_completed_time",
            ),
            (
                "capacity_source_row_id",
                "utf8",
                false,
                "capacity_source_row",
            ),
            ("capacity_source_identity", "utf8", false, "capacity_source"),
            ("settlement_currency", "utf8", false, "settlement_currency"),
            ("currency_source_identity", "utf8", false, "currency_source"),
            ("money_scale", "int64", false, "money_scale"),
            ("money_increment", "int64", false, "money_increment"),
        ],
        "cash_execution_evidence_v2" => &[
            ("source_row_id", "utf8", false, "execution_row_identity"),
            ("stream_id", "utf8", false, "execution_stream_identity"),
            ("symbol", "utf8", false, "instrument_identity"),
            ("instrument_id", "utf8", false, "instrument_identity"),
            ("event_timestamp", "timestamp_ns_utc", false, "event_time"),
            ("available_timestamp", "timestamp_ns_utc", false, "available_time"),
            ("session_label", "utf8", false, "session_identity"),
            ("open_price_atoms", "utf8", false, "raw_tradable_open_price_atoms"),
            ("close_price_atoms", "utf8", false, "raw_tradable_close_price_atoms"),
            ("price_scale", "int64", false, "price_scale"),
            ("price_increment", "int64", false, "price_increment"),
            ("raw_price_source_identity", "utf8", false, "raw_price_source"),
            ("price_basis", "utf8", false, "price_basis"),
            ("corporate_action_status", "utf8", false, "corporate_action_status"),
            ("capacity_atoms", "utf8", false, "prior_completed_capacity_atoms"),
            ("quantity_scale", "int64", false, "quantity_scale"),
            ("quantity_increment", "int64", false, "quantity_increment"),
            ("capacity_completed_at", "timestamp_ns_utc", false, "capacity_completed_time"),
            ("capacity_source_row_id", "utf8", false, "capacity_source_row"),
            ("capacity_source_identity", "utf8", false, "capacity_source"),
            ("settlement_currency", "utf8", false, "settlement_currency"),
            ("currency_source_identity", "utf8", false, "currency_source"),
            ("money_scale", "int64", false, "money_scale"),
            ("money_increment", "int64", false, "money_increment"),
        ],
        "cash_execution_evidence_v3" => &[
            ("source_row_id", "utf8", false, "execution_row_identity"),
            ("stream_id", "utf8", false, "execution_stream_identity"),
            ("symbol", "utf8", false, "instrument_identity"),
            ("instrument_id", "utf8", false, "instrument_identity"),
            ("event_timestamp", "timestamp_ns_utc", false, "event_time"),
            ("available_timestamp", "timestamp_ns_utc", false, "available_time"),
            ("session_label", "utf8", false, "session_identity"),
            ("open_price_atoms", "utf8", false, "raw_tradable_open_price_atoms"),
            ("close_price_atoms", "utf8", false, "raw_tradable_close_price_atoms"),
            ("open_source_f64_bits", "utf8", false, "source_open_float64_bits"),
            ("close_source_f64_bits", "utf8", false, "source_close_float64_bits"),
            ("open_source_precision", "utf8", false, "source_open_precision"),
            ("close_source_precision", "utf8", false, "source_close_precision"),
            ("open_normalization_method", "utf8", false, "open_tick_normalization"),
            ("close_normalization_method", "utf8", false, "close_tick_normalization"),
            ("price_scale", "int64", false, "price_scale"),
            ("price_increment", "int64", false, "price_increment"),
            ("raw_price_source_identity", "utf8", false, "raw_price_source"),
            ("price_basis", "utf8", false, "price_basis"),
            ("corporate_action_status", "utf8", false, "corporate_action_status"),
            ("capacity_atoms", "utf8", false, "prior_completed_capacity_atoms"),
            ("quantity_scale", "int64", false, "quantity_scale"),
            ("quantity_increment", "int64", false, "quantity_increment"),
            ("capacity_completed_at", "timestamp_ns_utc", false, "capacity_completed_time"),
            ("capacity_source_row_id", "utf8", false, "capacity_source_row"),
            ("capacity_source_identity", "utf8", false, "capacity_source"),
            ("settlement_currency", "utf8", false, "settlement_currency"),
            ("currency_source_identity", "utf8", false, "currency_source"),
            ("money_scale", "int64", false, "money_scale"),
            ("money_increment", "int64", false, "money_increment"),
        ],
        "cash_open_quote_evidence_v1" => &[
            ("quote_row_id", "utf8", false, "quote_row_identity"),
            ("execution_source_row_id", "utf8", false, "execution_row_identity"),
            ("stream_id", "utf8", false, "execution_stream_identity"),
            ("symbol", "utf8", false, "instrument_identity"),
            ("instrument_id", "utf8", false, "instrument_identity"),
            ("session_label", "utf8", false, "session_identity"),
            ("quote_event_timestamp", "timestamp_ns_utc", false, "quote_event_time"),
            ("quote_available_timestamp", "timestamp_ns_utc", false, "quote_available_time"),
            ("external_execution_sequence", "int64", false, "execution_event_sequence"),
            ("raw_price_atoms", "utf8", false, "raw_tradable_price_atoms"),
            ("price_scale", "int64", false, "price_scale"),
            ("price_increment", "int64", false, "price_increment"),
            ("price_field", "utf8", false, "raw_price_field"),
            ("raw_price_source_identity", "utf8", false, "raw_price_source"),
            ("price_basis", "utf8", false, "price_basis"),
            ("corporate_action_status", "utf8", false, "corporate_action_status"),
        ],
        "stock_basis_action_evidence_v1" | "stock_basis_action_evidence_v2" => &[
            ("source_row_id", "utf8", false, "stock_source_field"),
            ("symbol", "utf8", false, "stock_source_field"),
            ("session_label", "utf8", false, "stock_source_field"),
            ("evidence_scope", "utf8", false, "stock_source_field"),
            ("source_basis", "utf8", false, "stock_source_field"),
            ("quote_open", "float64", false, "stock_source_field"),
            ("quote_high", "float64", false, "stock_source_field"),
            ("quote_low", "float64", false, "stock_source_field"),
            ("quote_close", "float64", false, "stock_source_field"),
            ("quote_volume", "float64", false, "stock_source_field"),
            ("adj_close", "float64", false, "stock_source_field"),
            ("dividends", "float64", false, "stock_source_field"),
            ("stock_splits", "float64", false, "stock_source_field"),
            ("basis_asof", "utf8", false, "stock_source_field"),
            ("source_input_sha256", "utf8", false, "stock_source_field"),
        ],
        _ => return None,
    })
}

pub(super) fn validate_ordered_fields(table: &TableSpec) -> Result<(), String> {
    let expected = table_behavior_fields(&table.role)
        .ok_or_else(|| format!("table {} has unsupported role", table.table_id))?;
    let actual: Vec<_> = table
        .ordered_fields
        .iter()
        .map(|field| {
            (
                field.name.as_str(),
                field.arrow_type.as_str(),
                if matches!(table.role.as_str(),"stock_basis_action_evidence_v1"|"stock_basis_action_evidence_v2") && matches!(field.name.as_str(),"adj_close"|"dividends"|"stock_splits") {false} else {field.nullable},
                field.semantic_role.as_str(),
            )
        })
        .collect();
    if actual != expected {
        return Err(format!(
            "table {} ordered field behavior contract is invalid",
            table.table_id
        ));
    }
    Ok(())
}

pub(super) fn validate_stream_calendar(
    calendar_id: &str,
    timezone: &str,
    session_window_table: &str,
    calendars: &BTreeMap<String, CalendarSpec>,
) -> Result<(), String> {
    let calendar = calendars
        .get(calendar_id)
        .ok_or_else(|| format!("stream calendar {calendar_id} is missing"))?;
    if session_window_table != calendar_id || timezone != calendar.timezone {
        return Err(format!(
            "stream calendar {calendar_id} binding is inconsistent"
        ));
    }
    Ok(())
}

pub(super) fn flattened_tables(manifest: &MarketDataBundleV3) -> Vec<&TableSpec> {
    let mut tables = vec![&manifest.tables.execution_rows];
    tables.extend(manifest.tables.reference_rows.values());
    tables.extend(manifest.tables.session_windows.values());
    if let Some(table) = &manifest.tables.eligibility_mapping {
        tables.push(table);
    }
    if let Some(table) = &manifest.tables.cash_execution_evidence {
        tables.push(table);
    }
    if let Some(table) = &manifest.tables.cash_open_quote_evidence {
        tables.push(table);
    }
    if let Some(table) = &manifest.tables.stock_basis_action_evidence { tables.push(table); }
    tables.sort_by(|left, right| left.table_id.cmp(&right.table_id));
    tables
}

pub(super) fn normalize_draft_identities(manifest: &mut MarketDataBundleV3) {
    let zero = "0".repeat(64);
    manifest.seal.state = "sealed".to_string();
    manifest.seal.content_hash = zero.clone();
    manifest.bundle_id = format!("mdbv3-sha256-{zero}");
    manifest.lineage.execution.source_hash = zero.clone();
    for lineage in manifest.lineage.references.values_mut() {
        lineage.source_hash = zero.clone();
    }
    for calendar in manifest.calendars.values_mut() {
        calendar.logical_rows_hash = zero.clone();
    }
    manifest.tables.execution_rows.logical_rows_hash = zero.clone();
    for table in manifest.tables.reference_rows.values_mut() {
        table.logical_rows_hash = zero.clone();
    }
    for table in manifest.tables.session_windows.values_mut() {
        table.logical_rows_hash = zero.clone();
    }
    if let Some(table) = manifest.tables.eligibility_mapping.as_mut() {
        table.logical_rows_hash = zero.clone();
    }
    if let Some(table) = manifest.tables.cash_execution_evidence.as_mut() {
        table.logical_rows_hash = zero.clone();
    }
    if let Some(table) = manifest.tables.cash_open_quote_evidence.as_mut() {
        table.logical_rows_hash = zero.clone();
    }
    if let Some(table) = manifest.tables.stock_basis_action_evidence.as_mut() { table.logical_rows_hash = zero.clone(); }
    for units in manifest.lineage.source_units.values_mut() {
        for unit in units {
            unit.logical_rows_hash = zero.clone();
        }
    }
}

pub(super) fn recompute_seal_hash(manifest: &MarketDataBundleV3) -> Result<String, String> {
    let mut references = manifest.reference_streams.clone();
    references.sort_by(|left, right| left.feature_id.cmp(&right.feature_id));
    let calendars: Vec<Value> = manifest
        .calendars
        .iter()
        .map(|(key, value)| json!({"calendar_key": key, "calendar_id": value.calendar_id, "timezone": value.timezone, "rules_version": value.rules_version, "logical_rows_hash": value.logical_rows_hash, "session_window_table": value.session_window_table}))
        .collect();
    let lineage_references: Vec<Value> = manifest
        .lineage
        .references
        .iter()
        .map(|(feature_id, value)| json!({"feature_id": feature_id, "source_hash": value.source_hash, "connector_id": value.connector_id, "availability_model": value.availability_model}))
        .collect();
    let lineage_source_units: Vec<Value> = manifest
        .lineage
        .source_units
        .iter()
        .map(|(table_id, units)| json!({"table_id": table_id, "units": units}))
        .collect();
    let table_identities: Vec<Value> = flattened_tables(manifest)
        .into_iter()
        .map(|table| {
            let mut entry = serde_json::Map::new();
            entry.insert("table_id".to_string(), json!(table.table_id));
            entry.insert("role".to_string(), json!(table.role));
            entry.insert("transport".to_string(), json!(table.transport));
            entry.insert("row_count".to_string(), json!(table.row_count));
            entry.insert("ordered_fields".to_string(), json!(table.ordered_fields));
            entry.insert(
                "logical_rows_hash_algorithm".to_string(),
                json!(table.logical_rows_hash_algorithm),
            );
            entry.insert(
                "logical_rows_hash".to_string(),
                json!(table.logical_rows_hash),
            );
            if let Some(derivation) = &table.source_derivation_input {
                entry.insert("source_derivation_input".to_string(), json!(derivation));
            }
            if let Some(policy) = &table.stock_price_basis_policy {
                entry.insert("stock_price_basis_policy".to_string(), policy.clone());
            }
            Value::Object(entry)
        })
        .collect();
    let mut descriptor = json!({
        "descriptor_version": manifest.seal.descriptor_version,
        "schema_identity": {
            "schema_version": manifest.schema_version,
            "contract_id": manifest.contract_id,
            "ingress_contract": manifest.ingress_contract,
        },
        "quality_policy": manifest.quality,
        "aggregation_policy": manifest.aggregation_policy,
        "execution_stream": manifest.execution_stream,
        "reference_streams": references,
        "calendars": calendars,
        "finalized_lineage": {
            "finalized": manifest.lineage.finalized,
            "execution": manifest.lineage.execution,
            "references": lineage_references,
            "source_units": lineage_source_units,
        },
        "mapping_derivation_policy": manifest.mapping_derivation_policy,
        "table_identities": table_identities,
        "compatibility_policy": manifest.compatibility_policy,
    });
    if let Some(version) = &manifest.request_coverage_contract_version {
        if let Value::Object(map) = &mut descriptor {
            map.insert("request_coverage_contract_version".to_string(), json!(version));
        }
    }
    if let Some(evidence) = &manifest.expiring_futures_evidence {
        descriptor["expiring_futures_evidence_sha256"] =
            json!(crate::expiring_futures::exact_digest(evidence)?);
    }
    if let Some(evidence) = &manifest.multivenue_perpetual_evidence {
        descriptor["multivenue_perpetual_evidence_sha256"] =
            json!(crate::perpetual_portfolio::exact_digest(evidence).map_err(|err|err.to_string())?);
    }
    reject_non_nfc_or_float(&descriptor, "seal_descriptor")?;
    let canonical = serde_jcs::to_vec(&descriptor).map_err(|error| error.to_string())?;
    Ok(format!("{:x}", Sha256::digest(canonical)))
}

pub(super) fn reject_non_nfc_or_float(value: &Value, node: &str) -> Result<(), String> {
    match value {
        Value::Number(number) if number.is_f64() => {
            Err(format!("{node} contains a forbidden JSON float"))
        }
        Value::String(text) => validate_nfc(text),
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                reject_non_nfc_or_float(item, &format!("{node}[{index}]"))?;
            }
            Ok(())
        }
        Value::Object(items) => {
            for (key, item) in items {
                validate_nfc(key)?;
                reject_non_nfc_or_float(item, &format!("{node}.{key}"))?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(crate) fn validate_nfc(value: &str) -> Result<(), String> {
    if value.nfc().eq(value.chars()) {
        Ok(())
    } else {
        Err("MarketDataBundle v3 contains non-NFC Unicode".to_string())
    }
}

pub(super) fn validate_text_limits(value: &Value, node: &str) -> Result<(), String> {
    match value {
        Value::String(text) => {
            if text.len() > MAX_TEXT_BYTES {
                return Err(format!("{node} exceeds the UTF-8 string resource limit"));
            }
            validate_nfc(text)
        }
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                validate_text_limits(item, &format!("{node}[{index}]"))?;
            }
            Ok(())
        }
        Value::Object(items) => {
            for (key, item) in items {
                if key.len() > MAX_TEXT_BYTES {
                    return Err(format!("{node} contains an oversized object key"));
                }
                validate_nfc(key)?;
                validate_text_limits(item, &format!("{node}.{key}"))?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(super) fn validate_container_limits(
    value: &Value,
    node: &str,
    total_nodes: &mut usize,
) -> Result<(), String> {
    *total_nodes = total_nodes
        .checked_add(1)
        .ok_or_else(|| "manifest node count overflow".to_string())?;
    if *total_nodes > MAX_MANIFEST_NODES {
        return Err("MarketDataBundle v3 exceeds the manifest node resource limit".to_string());
    }
    match value {
        Value::Array(values) => {
            if values.len() > MAX_CONTAINER_ITEMS {
                return Err(format!("{node} exceeds the array resource limit"));
            }
            for (index, item) in values.iter().enumerate() {
                validate_container_limits(item, &format!("{node}[{index}]"), total_nodes)?;
            }
        }
        Value::Object(values) => {
            if values.len() > MAX_CONTAINER_ITEMS {
                return Err(format!("{node} exceeds the map resource limit"));
            }
            for (key, item) in values {
                validate_container_limits(item, &format!("{node}.{key}"), total_nodes)?;
            }
        }
        _ => {}
    }
    Ok(())
}

pub(super) fn is_lower_hex_64(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|item| item.is_ascii_digit() || (b'a'..=b'f').contains(&item))
}

#[cfg(test)]
mod xm1b_tests {
    use super::*;

    const MDB_V3_FIXTURE: &str = include_str!(
        "../../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
    );

    #[test]
    fn source_calendar_registry_requires_exact_id_version_and_timezone() {
        let mut calendar = CalendarSpec {
            calendar_id: "XNYS".into(),
            timezone: "America/New_York".into(),
            rules_version: "exchange_calendars-4.13.2".into(),
            logical_rows_hash: String::new(),
            session_window_table: "XNYS".into(),
        };
        assert!(validate_registered_source_schedule(&calendar).is_ok());
        calendar.rules_version = "exchange_calendars-unregistered".into();
        assert!(validate_registered_source_schedule(&calendar).is_err());
        calendar.rules_version = "exchange_calendars-4.13.2".into();
        calendar.timezone = "UTC".into();
        assert!(validate_registered_source_schedule(&calendar).is_err());
        calendar.timezone = "America/New_York".into();
        calendar.calendar_id = "CBOE_VIX_HISTORY_20261118".into();
        let registry: Value = serde_json::from_str(include_str!("../../../../runtime_contracts/calendar_registry.json")).unwrap();
        calendar.rules_version = registry[&calendar.calendar_id]["versions"][0].as_str().unwrap().into();
        assert!(validate_registered_source_schedule(&calendar).is_err());
    }

    #[test]
    fn xm1b_production_seal_hash_changes_for_alignment_policy_identity() {
        let mut manifest: MarketDataBundleV3 = serde_json::from_str(MDB_V3_FIXTURE).unwrap();
        let legacy_hash = recompute_seal_hash(&manifest).unwrap();
        let alignment = &mut manifest.reference_streams[0].feature_identity.alignment;
        alignment.policy_version =
            crate::engine_request::ExternalFeatureAlignmentPolicyV1::AsofAvailableV1;
        alignment.session_relation = "latest_available_at_destination_cutoff".to_string();
        alignment.carry_policy = "bounded_by_max_age".to_string();
        let asof_hash = recompute_seal_hash(&manifest).unwrap();
        assert_ne!(legacy_hash, asof_hash);
    }
}
