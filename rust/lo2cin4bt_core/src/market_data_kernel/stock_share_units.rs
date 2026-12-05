//! Explicit provider-to-historical share units; original stock evidence is immutable.
use super::*;
use arrow_array::{Int64Array, RecordBatchReader};

pub(crate) const RESTORE: &str = "restore_historical_share_units";
pub(crate) const NORMALIZATION: &str = "simulation_price_grid_half_up.v1";
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ShareFactor {
    pub numerator: i64,
    pub denominator: i64,
}
impl ShareFactor {
    pub(crate) fn value(self) -> f64 {
        self.numerator as f64 / self.denominator as f64
    }
}
fn gcd(mut a: i128, mut b: i128) -> i128 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a
}
pub(crate) fn restores(policy: &Value) -> bool {
    policy["schema_version"] == "stock_price_basis_policy.v3"
        && policy["execution_transform"] == RESTORE
}
pub(crate) fn validate_policy(policy: &Value) -> Result<(), String> {
    if !restores(policy)
        || policy["provider_quote_basis"] != "provider_split_adjusted"
        || policy["source_unit_policy"] != "split_adjusted_prices_dividends_volume_to_asof.v1"
        || policy["derived_price_normalization"] != NORMALIZATION
    {
        return Err("stock share unit policy invalid".into());
    }
    Ok(())
}
#[cfg(test)]
pub(crate) fn factor(
    rows: &BTreeMap<String, StockBasisRow>,
    symbol: &str,
    session: &str,
    asof: &str,
) -> Result<ShareFactor, String> {
    let date = asof.get(..10).ok_or("stock basis asof invalid")?;
    let mut events = BTreeMap::new();
    for row in rows.values().filter(|row| row.symbol == symbol) {
        if row.basis_asof != asof || row.session_label.as_str() > date {
            return Err("stock factor crosses asof".into());
        }
        let split = row.stock_splits.ok_or("split source coverage unknown")?;
        if !split.is_finite() || split < 0.0 {
            return Err("split ratio invalid".into());
        }
        if split == 0.0 {
            continue;
        }
        let ratio = crate::engine_runtime::position_decision::exact_allocation_weight(
            &serde_json::json!(split),
        )
        .map_err(|e| e.to_string())?;
        if ratio.numerator <= 0 || ratio.denominator <= 0 {
            return Err("split ratio nonpositive".into());
        }
        if events
            .insert(
                row.session_label.clone(),
                (ratio.numerator, ratio.denominator),
            )
            .is_some()
        {
            return Err("duplicate split effective session".into());
        }
    }
    factor_events(&events, session)
}
/// One validated split-only index for this immutable source map. No prices,
/// source identities, account events, or factor arithmetic are cached/changed.
type ShareFactorSchedule = BTreeMap<String, (String, BTreeMap<String, (i64, i64)>)>;

pub(crate) struct FactorIndex {
    symbols: ShareFactorSchedule,
}
impl FactorIndex {
    pub(crate) fn new(rows: &BTreeMap<String, StockBasisRow>) -> Result<Self, String> {
        Self::from_rows(rows.values())
    }
    pub(crate) fn new_for_symbols(rows: &BTreeMap<String, StockBasisRow>, wanted: &BTreeSet<String>) -> Result<Self, String> {
        Self::from_rows(rows.values().filter(|row|wanted.contains(&row.symbol)))
    }
    fn from_rows<'a>(rows: impl Iterator<Item=&'a StockBasisRow>) -> Result<Self,String> {
        let mut symbols = ShareFactorSchedule::new();
        for row in rows {
            let date=row.basis_asof.get(..10).ok_or("stock basis asof invalid")?;
            let (asof,events)=symbols.entry(row.symbol.clone()).or_insert_with(||(row.basis_asof.clone(),BTreeMap::new()));
            if *asof!=row.basis_asof || row.session_label.as_str()>date {return Err("stock factor crosses asof".into());}
            let split=row.stock_splits.ok_or("split source coverage unknown")?;
            if !split.is_finite() || split<0.0 {return Err("split ratio invalid".into());}
            if split==0.0 {continue;}
            let ratio=crate::engine_runtime::position_decision::exact_allocation_weight(&serde_json::json!(split)).map_err(|error|error.to_string())?;
            if ratio.numerator<=0 || ratio.denominator<=0 {return Err("split ratio nonpositive".into());}
            if events.insert(row.session_label.clone(),(ratio.numerator,ratio.denominator)).is_some() {return Err("duplicate split effective session".into());}
        }
        Ok(Self{symbols})
    }
    pub(crate) fn factor(&self,symbol:&str,session:&str,asof:&str)->Result<ShareFactor,String> {
        asof.get(..10).ok_or("stock basis asof invalid")?;
        match self.symbols.get(symbol) {
            Some((expected,events)) if expected==asof => factor_events(events,session),
            Some(_) => Err("stock factor crosses asof".into()),
            None => Ok(ShareFactor{numerator:1,denominator:1}),
        }
    }
}

fn factor_events(
    events: &BTreeMap<String, (i64, i64)>,
    session: &str,
) -> Result<ShareFactor, String> {
    let (mut numerator, mut denominator) = (1i128, 1i128);
    for (_, (n, d)) in events.range((
        std::ops::Bound::Excluded(session.to_string()),
        std::ops::Bound::Unbounded,
    )) {
        numerator = numerator
            .checked_mul(*n as i128)
            .ok_or("split factor numerator overflow")?;
        denominator = denominator
            .checked_mul(*d as i128)
            .ok_or("split factor denominator overflow")?;
        let divisor = gcd(numerator, denominator);
        numerator /= divisor;
        denominator /= divisor;
        i64::try_from(numerator).map_err(|_| "split factor numerator bounds")?;
        i64::try_from(denominator).map_err(|_| "split factor denominator bounds")?;
    }
    Ok(ShareFactor {
        numerator: i64::try_from(numerator).map_err(|_| "factor bounds")?,
        denominator: i64::try_from(denominator).map_err(|_| "factor bounds")?,
    })
}
pub(crate) fn price_atoms(
    original: f64,
    factor: ShareFactor,
    scale: i64,
    increment: i64,
) -> Result<i64, String> {
    if !original.is_finite() || original <= 0.0 || !(0..=18).contains(&scale) || increment <= 0 {
        return Err("derived price inputs invalid".into());
    }
    let derived = original * factor.value();
    let divisor = 10_f64.powi(scale as i32);
    let ticks = derived * divisor / increment as f64;
    if !ticks.is_finite() || ticks <= 0.0 || ticks >= i64::MAX as f64 {
        return Err("derived price bounds".into());
    }
    let atoms = (ticks + 0.5).floor() as i64;
    let atoms = atoms
        .checked_mul(increment)
        .ok_or("derived price overflow")?;
    if atoms <= 0
        || (derived - atoms as f64 / divisor).abs()
            > increment as f64 / divisor / 2.0 + derived.abs() * f64::EPSILON * 4.0
    {
        return Err("derived price half grid guard".into());
    }
    Ok(atoms)
}
pub(crate) fn capacity_atoms(
    provider_volume: f64,
    execution_factor: ShareFactor,
    scale: i64,
    increment: i64,
) -> Result<i64, String> {
    if !provider_volume.is_finite()
        || provider_volume < 0.0
        || !(0..=18).contains(&scale)
        || increment <= 0
    {
        return Err("derived capacity inputs invalid".into());
    }
    let ticks =
        provider_volume / execution_factor.value() * 10_f64.powi(scale as i32) / increment as f64;
    if !ticks.is_finite() || ticks < 0.0 || ticks >= i64::MAX as f64 {
        return Err("derived capacity bounds".into());
    }
    (ticks.floor() as i64)
        .checked_mul(increment)
        .ok_or_else(|| "derived capacity overflow".into())
}
pub(crate) fn restored_rows(
    rows: &BTreeMap<String, StockBasisRow>,
    policy: &Value,
) -> Result<BTreeMap<String, StockBasisRow>, String> {
    validate_policy(policy)?;
    let factors=FactorIndex::new(rows)?;
    rows.iter()
        .map(|(id, row)| {
            let factor = factors.factor(&row.symbol, &row.session_label, &row.basis_asof)?;
            let mut derived = row.clone();
            let f = factor.value();
            derived.quote_open *= f;
            derived.quote_high *= f;
            derived.quote_low *= f;
            derived.quote_close *= f;
            derived.quote_volume /= f;
            derived.dividends = derived.dividends.map(|value| value * f);
            Ok((id.clone(), derived))
        })
        .collect()
}

/// Source-only derivation. No journal, positions, entitlement or settlement is created.
pub(super) fn derive_execution_evidence(
    input: &Path,
    output: &Path,
    rows: &BTreeMap<String, StockBasisRow>,
    policy: &Value,
) -> Result<(), String> {
    validate_policy(policy)?;
    let factors=FactorIndex::new(rows)?;
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(File::open(input).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?
            .with_batch_size(4096)
            .build()
            .map_err(|e| e.to_string())?;
    let schema = reader.schema();
    let mut writer = ArrowWriter::try_new(
        File::create(output).map_err(|e| e.to_string())?,
        schema.clone(),
        None,
    )
    .map_err(|e| e.to_string())?;
    for batch in reader {
        let batch = batch.map_err(|e| e.to_string())?;
        let text = |name: &str, index: usize| -> Result<&str, String> {
            let a = batch
                .column_by_name(name)
                .and_then(|a| a.as_any().downcast_ref::<StringArray>())
                .ok_or_else(|| format!("derived evidence field {name}"))?;
            if a.is_null(index) {
                return Err("derived evidence null".into());
            }
            Ok(a.value(index))
        };
        let integer = |name: &str, index: usize| -> Result<i64, String> {
            let a = batch
                .column_by_name(name)
                .and_then(|a| a.as_any().downcast_ref::<Int64Array>())
                .ok_or_else(|| format!("derived evidence scale {name}"))?;
            if a.is_null(index) {
                return Err("derived evidence null scale".into());
            }
            Ok(a.value(index))
        };
        let mut opens = Vec::new();
        let mut closes = Vec::new();
        let mut capacities = Vec::new();
        for index in 0..batch.num_rows() {
            let id = text("source_row_id", index)?;
            let row = rows.get(id).ok_or("derived stock parent missing")?;
            if row.scope != "execution_parent"
                || row.symbol != text("symbol", index)?
                || row.session_label != text("session_label", index)?
            {
                return Err("derived stock parent identity differs".into());
            }
            for (prefix, quote) in [("open", row.quote_open), ("close", row.quote_close)] {
                let bits =
                    u64::from_str_radix(text(&format!("{prefix}_source_f64_bits"), index)?, 16)
                        .map_err(|e| e.to_string())?;
                if bits != quote.to_bits() {
                    return Err("derived original source bits differ".into());
                }
            }
            let factor = factors.factor(&row.symbol, &row.session_label, &row.basis_asof)?;
            let scale = integer("price_scale", index)?;
            let increment = integer("price_increment", index)?;
            opens.push(price_atoms(row.quote_open, factor, scale, increment)?.to_string());
            closes.push(price_atoms(row.quote_close, factor, scale, increment)?.to_string());
            let previous = text("capacity_source_row_id", index)?;
            let capacity = if previous == id {
                0
            } else {
                let prior = rows
                    .get(previous)
                    .ok_or("derived capacity original parent missing")?;
                if prior.symbol != row.symbol || prior.session_label >= row.session_label {
                    return Err("derived capacity source is not previous completed".into());
                }
                capacity_atoms(
                    prior.quote_volume,
                    factor,
                    integer("quantity_scale", index)?,
                    integer("quantity_increment", index)?,
                )?
            };
            capacities.push(capacity.to_string());
        }
        let mut columns = batch.columns().to_vec();
        for (name, values) in [
            ("open_price_atoms", opens),
            ("close_price_atoms", closes),
            ("capacity_atoms", capacities),
        ] {
            columns[schema.index_of(name).map_err(|e| e.to_string())?] =
                Arc::new(StringArray::from(values));
        }
        for name in ["open_normalization_method", "close_normalization_method"] {
            columns[schema.index_of(name).map_err(|e| e.to_string())?] =
                Arc::new(StringArray::from(vec![NORMALIZATION; batch.num_rows()]));
        }
        writer
            .write(&RecordBatch::try_new(schema.clone(), columns).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
    }
    writer.close().map_err(|e| e.to_string())?;
    Ok(())
}

pub(super) fn database_factor(
    database: &Connection,
    symbol: &str,
    session: &str,
    policy: &Value,
) -> Result<ShareFactor, String> {
    validate_policy(policy)?;
    let asof = policy["basis_asof"]
        .as_str()
        .ok_or("restoration asof missing")?;
    let date = asof.get(..10).ok_or("restoration asof invalid")?;
    let mut query=database.prepare("SELECT session_label,split_ratio,basis_asof FROM stock_share_events WHERE symbol=?1 ORDER BY session_label").map_err(|e|e.to_string())?;
    let mut events = BTreeMap::new();
    let rows = query
        .query_map(params![symbol], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, f64>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .map_err(|e| e.to_string())?;
    for row in rows {
        let (label, split, basis_asof) = row.map_err(|e| e.to_string())?;
        if basis_asof != asof || label.as_str() > date || !split.is_finite() || split <= 0.0 {
            return Err("restoration event/asof differs".into());
        }
        let ratio = crate::engine_runtime::position_decision::exact_allocation_weight(
            &serde_json::json!(split),
        )
        .map_err(|e| e.to_string())?;
        if events
            .insert(label, (ratio.numerator, ratio.denominator))
            .is_some()
        {
            return Err("duplicate effective split".into());
        }
    }
    factor_events(&events, session)
}

pub(crate) fn financial_rows(
    rows: &BTreeMap<String, StockBasisRow>,
    policy: &Value,
    scales: &crate::cash_quantity::ScaleSpec,
) -> Result<BTreeMap<String, StockBasisRow>, String> {
    if !restores(policy) {
        return Ok(rows.clone());
    }
    let mut derived = restored_rows(rows, policy)?;
    let scale = 10_f64.powi(scales.price_scale as i32);
    for row in derived.values_mut() {
        for quote in [
            &mut row.quote_open,
            &mut row.quote_high,
            &mut row.quote_low,
            &mut row.quote_close,
        ] {
            *quote = price_atoms(
                *quote,
                ShareFactor {
                    numerator: 1,
                    denominator: 1,
                },
                i64::from(scales.price_scale),
                scales.price_increment,
            )? as f64
                / scale;
        }
    }
    Ok(derived)
}

pub(super) fn verify_derivation_input(
    root: &Path,
    spec: &TableSpec,
) -> Result<Option<PathBuf>, String> {
    verify_derivation_input_with_checkpoint(root, spec, &mut || Ok(()))
}

pub(super) fn verify_derivation_input_with_checkpoint(
    root: &Path, spec: &TableSpec, checkpoint: &mut dyn FnMut() -> Result<(), String>,
) -> Result<Option<PathBuf>, String> {
    let Some(input) = &spec.source_derivation_input else {
        return Ok(None);
    };
    if spec.role != "cash_execution_evidence_v3"
        || spec
            .stock_price_basis_policy
            .as_ref()
            .is_none_or(|policy| !super::stock_share_units::restores(policy))
        || input.sha256.len() != 64
        || !input.sha256.bytes().all(|c| c.is_ascii_hexdigit())
    {
        return Err("stock source derivation input invalid".into());
    }
    let relative = Path::new(&input.path);
    if relative.as_os_str().is_empty()
        || relative.is_absolute()
        || relative
            .components()
            .any(|part| !matches!(part, Component::Normal(_)))
    {
        return Err("stock derivation path invalid".into());
    }
    let canonical_root = root.canonicalize().map_err(|e| e.to_string())?;
    let mut current = canonical_root.clone();
    for component in relative.components() {
        current.push(component.as_os_str());
        let meta = std::fs::symlink_metadata(&current).map_err(|e| e.to_string())?;
        if meta.file_type().is_symlink() || is_windows_reparse_point(&meta) {
            return Err("stock derivation path contains symlink".into());
        }
    }
    let leaf_meta = std::fs::symlink_metadata(&current).map_err(|e| e.to_string())?;
    if !leaf_meta.is_file() {
        return Err("stock derivation input must be a regular file".into());
    }
    let canonical_path = current.canonicalize().map_err(|e| e.to_string())?;
    if !canonical_path.starts_with(&canonical_root) {
        return Err("stock derivation path escapes root".into());
    }
    if super::ingress_validation::sha256_file_with_checkpoint(&canonical_path, checkpoint)?
        != input.sha256
    {
        return Err("original cash derivation input SHA differs".into());
    }
    Ok(Some(canonical_path))
}

#[cfg(test)]
mod factor_index_tests {
    use super::*;
    #[test]
    fn r2_factor_index_saved_source_equivalence_and_benchmark() {
        let Ok(path)=std::env::var("LO2CIN4BT_R2_SAVED_REQUEST") else{return;};
        let saved:Value=serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let manifest:crate::market_data_kernel::MarketDataBundleV3=serde_json::from_value(saved["arguments"][1].clone()).unwrap();
        let root=Path::new(saved["keywords"]["market_data_bundle_root"].as_str().unwrap());
        let spec=manifest.tables.stock_basis_action_evidence.as_ref().unwrap();
        let rows=crate::market_data_kernel::read_stock_basis_rows(&root.join(&spec.path)).unwrap();
        assert!(rows.len()<=32768);
        let before=std::time::Instant::now();
        let reference=rows.values().map(|row|factor(&rows,&row.symbol,&row.session_label,&row.basis_asof).unwrap()).collect::<Vec<_>>();
        let legacy_seconds=before.elapsed().as_secs_f64();
        let before=std::time::Instant::now();let indexed=FactorIndex::new(&rows).unwrap();
        let after=rows.values().map(|row|indexed.factor(&row.symbol,&row.session_label,&row.basis_asof).unwrap()).collect::<Vec<_>>();
        let indexed_seconds=before.elapsed().as_secs_f64();assert_eq!(reference,after);
        let sample=rows.values().next().unwrap().clone();
        let mut unknown=BTreeMap::from([("unknown".into(),sample.clone())]);unknown.get_mut("unknown").unwrap().stock_splits=None;
        assert!(factor(&unknown,&sample.symbol,&sample.session_label,&sample.basis_asof).is_err());assert!(FactorIndex::new(&unknown).is_err());
        let mut mismatch=BTreeMap::from([("one".into(),sample.clone()),("two".into(),sample.clone())]);mismatch.get_mut("two").unwrap().basis_asof="2026-10-15T00:00:00Z".into();
        assert!(factor(&mismatch,&sample.symbol,&sample.session_label,&sample.basis_asof).is_err());assert!(FactorIndex::new(&mismatch).is_err());
        let mut duplicate=sample.clone();duplicate.stock_splits=Some(2.0);let duplicates=BTreeMap::from([("one".into(),duplicate.clone()),("two".into(),duplicate)]);
        assert!(factor(&duplicates,&sample.symbol,&sample.session_label,&sample.basis_asof).is_err());assert!(FactorIndex::new(&duplicates).is_err());
        let overflow=(1..=3).map(|day| {let mut row=sample.clone();row.session_label=format!("2020-01-0{day}");row.stock_splits=Some(4503599627370496.0);(day.to_string(),row)}).collect::<BTreeMap<_,_>>();
        assert!(factor(&overflow,&sample.symbol,"2019-12-31",&sample.basis_asof).is_err());assert!(FactorIndex::new(&overflow).unwrap().factor(&sample.symbol,"2019-12-31",&sample.basis_asof).is_err());
        println!("FACTOR_INDEX_BENCHMARK {}",serde_json::json!({"status":"pass","rows":rows.len(),"all_source_factors_exact":true,"legacy_seconds":legacy_seconds,"indexed_build_and_lookup_seconds":indexed_seconds,"speedup":legacy_seconds/indexed_seconds,"asof_coverage_duplicate_overflow_guards":true}));
    }
}
