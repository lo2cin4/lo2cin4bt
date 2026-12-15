pub(crate) mod account_sections;
pub(crate) mod backtest;
pub(crate) mod market_data_ingress;
pub(crate) mod perpetual_reports;
pub(crate) mod selected_replay;
pub(crate) mod wfa;

#[cfg(test)]
fn test_admission(root: &std::path::Path, config: &serde_json::Value, strategy: Option<&serde_json::Value>) -> crate::strategy_sources::Admission {
    let bytes = strategy.map(|s| s.to_string());
    let mut source = strategy.unwrap_or(config).clone();
    let formulas = crate::strategy_compiler::formula::normalize(&mut source, root).unwrap();
    crate::strategy_sources::Admission::new(config.to_string().as_bytes(), bytes.as_deref().map(str::as_bytes), formulas)
}
