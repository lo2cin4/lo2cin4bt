//! Shared queue/engine contract. Hash source bytes, including whitespace and BOM.
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};

/// The caller chooses the purpose. Strategy JSON never selects its own privileges.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AdmissionIntent {
    #[default]
    NewRun,
    HistoricalRead,
    CompatibilityVerification,
}

impl AdmissionIntent {
    /// Only the verification harness supplies out-of-band pins for its synthetic
    /// historical inputs. A draft edit, another workspace or a missing pin always
    /// gets normal admission. No field in a strategy can opt into compatibility.
    pub(crate) fn for_submission(root: &Path, content: &str) -> Self {
        let Some(pins) = std::env::var_os("LO2CIN4BT_VERIFICATION_INPUTS") else {
            return Self::NewRun;
        };
        let Ok((workspace, hashes)) =
            serde_json::from_str::<(PathBuf, Vec<String>)>(&pins.to_string_lossy())
        else {
            return Self::NewRun;
        };
        if workspace.is_absolute()
            && root
                .canonicalize()
                .is_ok_and(|path| workspace.canonicalize().as_ref().ok() == Some(&path))
            && hashes.contains(&digest(content.as_bytes()))
        {
            Self::CompatibilityVerification
        } else {
            Self::NewRun
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Admission {
    pub schema_version: Version,
    pub config_sha256: String,
    pub strategy_sha256: Option<String>,
    pub formulas: BTreeMap<String, String>,
}

#[derive(Clone, Deserialize, Serialize)]
pub(crate) enum Version {
    #[serde(rename = "execution_dependencies.v1")]
    V1,
}

impl Admission {
    pub fn new(config: &[u8], strategy: Option<&[u8]>, formulas: BTreeMap<String, String>) -> Self {
        Self {
            schema_version: Version::V1,
            config_sha256: digest(config),
            strategy_sha256: strategy.map(digest),
            formulas,
        }
    }
}

pub(crate) fn digest(data: &[u8]) -> String {
    format!("{:x}", Sha256::digest(data))
}

pub(crate) fn content_hash(bytes: &[u8]) -> String {
    finish_content_hash(Sha256::new_with_prefix(bytes))
}

pub(crate) fn finish_content_hash(hasher: Sha256) -> String {
    format!("sha256:{:x}", hasher.finalize())
}

/// Reject retired searches before reading any referenced strategy or market data.
pub(crate) fn unsupported_search(config: &serde_json::Value) -> Option<&'static str> {
    use serde_json::Value;
    fn kind(value: &Value) -> Option<&'static str> {
        let name = value.as_str().or_else(|| value["type"].as_str())?;
        match name.trim().to_ascii_lowercase().replace('-', "_").as_str() {
            "optuna" => Some("optuna_search"),
            "kmeans" | "dense_kmeans" | "cluster_median" | "robust" | "robust_clustering" => {
                Some("robust_selection")
            }
            _ => None,
        }
    }
    let optimizer = &config["optimizer"];
    kind(optimizer).or_else(|| {
        [config, optimizer].into_iter().find_map(|section| {
            let enabled = |key: &str| !section[key].is_null() && section[key] != false;
            if enabled("optuna") {
                Some("optuna_search")
            } else if [
                "robust_selector",
                "robust_clustering",
                "clustering",
                "kmeans",
            ]
            .into_iter()
            .any(enabled)
            {
                Some("robust_selection")
            } else {
                ["selection", "selector", "selection_method"]
                    .into_iter()
                    .find_map(|key| kind(&section[key]))
            }
        })
    })
}

pub(crate) const UNSUPPORTED_SEARCH: &str =
    "Optuna and robust-clustering WFA are unavailable in Pure Rust v3.0.0. Use Rust rolling or anchored grid WFA.";

pub(crate) const EXAMPLES: &str = "backtester/contracts/strategy/examples";

pub(crate) const BUILTINS: &[&str] = &[
    "strategy-run-btcusdt-binance-1m-sma-wide-matrix-example.json",
    "strategy-run-btcusdt-binance-1m-drop-2-5pct-hold-1-20-matrix-example.json",
    "strategy-run-btcusdt-binance-monthly-nth-weekday-same-session-matrix-example.json",
    "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json",
    "strategy-run-qqq-tlt-gld-yfinance-monthly-hedge-overlay-example.json",
    "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json",
    "strategy-run-spy-qqq-yfinance-monthly-pair-spread-example.json",
    "strategy-run-us-etf-yfinance-daily-selection-timing-momentum-sma-example.json",
    "strategy-run-us-sector-etf-yfinance-monthly-12-1-long-short-rotation-example.json",
    "strategy-run-voo-gld-yfinance-daily-momentum90-sma250-rotation-example.json",
    "strategy-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json",
];

pub(crate) fn strategy_source(
    repo: &Path,
    product: &Path,
    wrapper: &Path,
    reference: &str,
) -> Result<PathBuf, String> {
    let normalized = reference.replace('\\', "/");
    let relative = Path::new(&normalized);
    if normalized.contains([':', '\0'])
        || relative
            .extension()
            .is_none_or(|ext| !ext.eq_ignore_ascii_case("json"))
        || !relative
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
    {
        return Err("WFA strategy_run_path must be a repo-relative JSON path.".into());
    }
    let canonical = |p: &Path| p.canonicalize().map_err(|err| err.to_string());
    let repo = canonical(repo)?;
    let examples = canonical(product)?.join(EXAMPLES);
    let wrapper = canonical(wrapper)?;
    let builtin = wrapper.parent() == Some(&examples)
        && wrapper
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("wfa-run-"));
    let named = relative
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or("Missing strategy name")?;
    let path = if builtin && relative.parent() == Some(Path::new("workspace/runs")) {
        examples.join(named)
    } else if let Ok(key) = relative.strip_prefix(EXAMPLES) {
        examples.join(key)
    } else if relative.components().count() == 1 {
        wrapper
            .parent()
            .ok_or("Missing WFA wrapper directory")?
            .join(relative)
    } else {
        repo.join(relative)
    };
    if builtin
        && !(path.parent() == Some(&examples) && BUILTINS.contains(&named)
            || path.parent() == Some(&examples.join("wfa-support")))
    {
        return Err("Builtin WFA references a non-authoritative strategy.".into());
    }
    let resolved = canonical(&path)?;
    let confined = if builtin || relative.starts_with(EXAMPLES) {
        resolved.starts_with(&examples) && path == resolved
    } else {
        resolved.starts_with(repo) && path == resolved
    };
    if !confined || !resolved.is_file() {
        return Err("Referenced strategy_run escaped its authoritative location.".into());
    }
    Ok(resolved)
}
