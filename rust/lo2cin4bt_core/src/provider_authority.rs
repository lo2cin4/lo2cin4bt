use std::collections::{BTreeMap, BTreeSet};

use serde::Deserialize;
use thiserror::Error;

const ACTIVE_REGISTRY_JSON: &str =
    include_str!("../../../backtester/contracts/runtime/provider-connector-authority-v1.json");

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderConnectorAuthority {
    pub schema_version: String,
    pub contract_id: String,
    pub registry_role: String,
    pub bundle_contract: String,
    pub migration_policy: String,
    pub fallback_policy: String,
    pub file_route_selectors: Vec<String>,
    pub connectors: BTreeMap<String, ConnectorAuthority>,
    pub aliases: BTreeMap<String, AliasBinding>,
    #[serde(default)]
    pub activation_prerequisites: Vec<ActivationPrerequisite>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectorAuthority {
    pub source_kind: String,
    pub connector_id: String,
    pub language: String,
    pub output_contract: Option<String>,
    pub transport_shape: String,
    pub supported_scopes: Vec<String>,
    pub activation_state: String,
    pub executable_authority_count: u8,
    #[serde(default)]
    pub certified_source_selectors: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivationPrerequisite {
    pub prerequisite_id: String,
    pub status: String,
    pub required_resolution: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AliasBinding {
    pub source_kind: String,
    pub canonical_source_id: String,
    pub executable: bool,
    pub connector_id: Option<String>,
}

#[derive(Debug, Error)]
pub enum ProviderAuthorityError {
    #[error("provider authority JSON is invalid: {0}")]
    InvalidJson(#[from] serde_json::Error),
    #[error(
        "provider authority registry_role={0} is not executable; target_blueprint is forbidden"
    )]
    NonRuntimeRole(String),
    #[error("provider authority runtime invariant failed: {0}")]
    InvalidRuntime(String),
}

pub fn active_provider_connector_authority(
) -> Result<ProviderConnectorAuthority, ProviderAuthorityError> {
    parse_active_provider_connector_authority(ACTIVE_REGISTRY_JSON)
}


pub(crate) fn is_external_provider(name: &str) -> bool {
    static PROVIDERS: std::sync::LazyLock<BTreeSet<String>> = std::sync::LazyLock::new(|| {
        let registry = active_provider_connector_authority().expect("embedded active provider authority");
        registry.connectors.into_iter()
            .filter_map(|(name, c)| (c.source_kind == "provider").then_some(name))
            .chain(registry.aliases.into_iter().filter_map(|(name, a)| (a.source_kind == "provider").then_some(name)))
            .collect()
    });
    PROVIDERS.contains(&name.trim().to_ascii_lowercase())
}

pub fn parse_active_provider_connector_authority(
    raw: &str,
) -> Result<ProviderConnectorAuthority, ProviderAuthorityError> {
    let authority: ProviderConnectorAuthority = serde_json::from_str(raw)?;
    if authority.registry_role != "active_runtime" {
        return Err(ProviderAuthorityError::NonRuntimeRole(
            authority.registry_role.clone(),
        ));
    }
    for prerequisite in &authority.activation_prerequisites {
        if prerequisite.prerequisite_id.trim().is_empty()
            || prerequisite.required_resolution.trim().is_empty()
        {
            return Err(ProviderAuthorityError::InvalidRuntime(
                "activation prerequisite identity and resolution are required".to_string(),
            ));
        }
        if prerequisite.status != "pass" {
            return Err(ProviderAuthorityError::InvalidRuntime(format!(
                "activation prerequisite {} is {}",
                prerequisite.prerequisite_id, prerequisite.status
            )));
        }
    }
    if authority.schema_version != "provider_connector_authority.v1"
        || authority.contract_id != "lo2cin4bt.provider_connector_authority.v1"
        || authority.bundle_contract != "market_data_bundle.v3"
        || authority.migration_policy != "atomic_cutover"
        || authority.fallback_policy != "forbidden"
        || authority.file_route_selectors != ["file"]
    {
        return Err(ProviderAuthorityError::InvalidRuntime(
            "runtime policy does not match the active contract".to_string(),
        ));
    }
    let expected: BTreeSet<&str> = [
        "binance", "coinbase", "yfinance", "futu", "ibkr", "csv", "parquet", "xlsx",
    ]
    .into_iter()
    .collect();
    if authority
        .connectors
        .keys()
        .map(String::as_str)
        .collect::<BTreeSet<_>>()
        != expected
    {
        return Err(ProviderAuthorityError::InvalidRuntime(
            "canonical connector set is incomplete".to_string(),
        ));
    }
    let mut connector_ids = BTreeSet::new();
    for (source_id, connector) in &authority.connectors {
        let expected_source_kind = if matches!(source_id.as_str(), "csv" | "parquet" | "xlsx") {
            "file_source"
        } else {
            "provider"
        };
        if connector.source_kind != expected_source_kind {
            return Err(ProviderAuthorityError::InvalidRuntime(format!(
                "canonical source {source_id} must have source_kind={expected_source_kind}"
            )));
        }
        let expected_scopes = if expected_source_kind == "file_source"
            || authority.bundle_contract == "market_data_bundle.v3"
        {
            vec!["execution", "reference"]
        } else {
            vec!["execution"]
        };
        if connector.supported_scopes != expected_scopes {
            return Err(ProviderAuthorityError::InvalidRuntime(format!(
                "canonical source {source_id} scopes do not match the active runtime"
            )));
        }
        if !matches!(connector.language.as_str(), "python" | "rust")
            || !connector
                .connector_id
                .contains(&format!("_{}_", connector.language))
        {
            return Err(ProviderAuthorityError::InvalidRuntime(format!(
                "canonical source {source_id} connector language identity is invalid"
            )));
        }
        let output_is_internal = connector.output_contract.is_none()
            && matches!(
                connector.transport_shape.as_str(),
                "python_dict_of_wide_dataframes" | "python_reference_dataframe"
            );
        let output_is_ingress = connector.output_contract.as_deref()
            == Some("market_data_ingress_batch.v1")
            && connector.transport_shape == "arrow_record_batch";
        if !output_is_internal && !output_is_ingress {
            return Err(ProviderAuthorityError::InvalidRuntime(format!(
                "canonical source {source_id} output contract and transport do not match"
            )));
        }
        if authority.bundle_contract == "market_data_bundle.v3" && !output_is_ingress {
            return Err(ProviderAuthorityError::InvalidRuntime(format!(
                "active v3 source {source_id} must emit Arrow ingress v1"
            )));
        }
        if connector.activation_state != "active" || connector.executable_authority_count != 1 {
            return Err(ProviderAuthorityError::InvalidRuntime(
                "each connector must have one active executable authority".to_string(),
            ));
        }
        if !connector_ids.insert(connector.connector_id.as_str()) {
            return Err(ProviderAuthorityError::InvalidRuntime(
                "connector_id must be globally unique".to_string(),
            ));
        }
    }
    for binding in authority.aliases.values() {
        let canonical = authority
            .connectors
            .get(&binding.canonical_source_id)
            .ok_or_else(|| {
                ProviderAuthorityError::InvalidRuntime(
                    "alias points to an unknown canonical source".to_string(),
                )
            })?;
        if binding.executable
            || binding.connector_id.is_some()
            || binding.source_kind != canonical.source_kind
        {
            return Err(ProviderAuthorityError::InvalidRuntime(
                "aliases may normalize identity only".to_string(),
            ));
        }
    }
    Ok(authority)
}
