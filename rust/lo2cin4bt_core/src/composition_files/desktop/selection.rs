//! Read-only selection shares the submission descriptor and the execution reader.
use super::{io, response, sources};
use serde_json::{json, Value};
use std::path::Path;

pub(super) struct SourceError {
    code: &'static str,
    pub(super) message: String,
}

impl SourceError {
    pub(super) fn identity(message: &str) -> Self {
        Self {
            code: "source_identity_invalid",
            message: message.into(),
        }
    }

    pub(super) fn validation(message: impl Into<String>) -> Self {
        Self {
            code: "source_not_validated",
            message: message.into(),
        }
    }

    pub(super) fn holdings(message: impl Into<String>) -> Self {
        Self {
            code: "source_actual_holdings_missing",
            message: message.into(),
        }
    }

    pub(super) fn role(role: &str) -> fn(String) -> Self {
        match role {
            "execution_equity_curve"
            | "perpetual_account_history"
            | "perpetual_valuation_series"
            | "cash_valuation_series"
            | "cash_valuation_manifest"
            | "cash_valuation_result" => Self::holdings,
            _ => |message| Self {
                code: "source_ledger_missing",
                message,
            },
        }
    }
}

impl From<String> for SourceError {
    fn from(message: String) -> Self {
        Self {
            code: "source_provenance_missing",
            message,
        }
    }
}

impl From<&str> for SourceError {
    fn from(message: &str) -> Self {
        message.to_owned().into()
    }
}

pub(crate) fn select(payload: Value, canceled: &dyn Fn() -> bool) -> Result<Value, String> {
    Ok(verify(&payload, canceled).unwrap_or_else(|err| response(409, err.code, &err.message)))
}

fn verify(payload: &Value, canceled: &dyn Fn() -> bool) -> Result<Value, SourceError> {
    let run = payload["run_id"].as_str().unwrap_or_default();
    let candidate = payload["candidate_id"].as_str().unwrap_or_default();
    if !io::safe_id(run) || candidate.trim().is_empty() || candidate.len() > 256 {
        return Err(SourceError::identity("Invalid composition source identity"));
    }
    let repo = Path::new(super::string(&payload["repo_root"])?)
        .canonicalize()
        .map_err(super::error)?;
    let root = repo.join("outputs").join("app");
    super::safe_path(&repo.join("outputs"))?;
    super::safe_path(&root)?;
    let (saved, files) = sources::resolve(&root, run, candidate, 10000, canceled)?;
    let source =
        super::super::source::load(&root, &saved, &mut io::ReadBudget::default(), canceled)
            .map_err(SourceError::validation)?;
    let observations = &source.observations;
    let start = observations
        .first()
        .ok_or_else(|| SourceError::validation("No source observations"))?
        .time_ms;
    let end = observations.last().unwrap().valid_until_ms;
    if observations.len() < 2 || start >= end {
        return Err(SourceError::validation("Invalid source coverage window"));
    }
    Ok(json!({"status":200,"files":files,"body":{
        "schema_version":"strategy_composition_source_selection.v1",
        "identity":saved.identity,"valuation_currency":saved.valuation_currency,
        "calendar_id":saved.calendar_id,"period_seconds":saved.period_seconds,
        "daily":saved.daily,"symbols":saved.symbols,
        "coverage_start_ms":start,"coverage_end_ms":end
    }}))
}
