use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs::File;
use std::io::Read;
use std::path::Path;
use unicode_normalization::is_nfc;

const MAX_BYTES: u64 = 4 * 1024 * 1024;
const BUILTIN_SPEC: &[u8] = include_bytes!("../../../../dataloader/contracts/binance-usdm-archived-contract-spec.v1.json");
pub(crate) const BUILTIN_SHA256: &str = "c09db3c04632fed5d6be46b5f56457cc4214df9ae8991a0ddd52d36690dc819b";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Archive {
    schema_version: String,
    source_url: String,
    captured_at: String,
    contracts: Vec<Contract>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Contract {
    symbol: String,
    contract_type: String,
    quote_asset: String,
    margin_asset: String,
    tick_size: String,
    step_size: String,
}

pub(crate) fn valid_digest(digest: &str) -> bool {
    digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub(super) fn valid_symbol(symbol: &str) -> bool {
    symbol.strip_suffix("USDT").is_some_and(|base| !base.is_empty())
        && symbol.len() <= 32
        && is_nfc(symbol)
        && symbol.chars().all(|c| c.is_alphanumeric() && !c.is_lowercase())
}

fn positive_decimal(value: &str) -> bool {
    let (integer, fraction) = value.split_once('.').unwrap_or((value, "0"));
    !integer.is_empty() && !fraction.is_empty() && integer.len() <= 18 && fraction.len() <= 18
        && integer.bytes().chain(fraction.bytes()).all(|b| b.is_ascii_digit())
        && integer.bytes().chain(fraction.bytes()).any(|b| b != b'0')
}

pub(super) fn load(path: &Path, digest: &str) -> Result<BTreeSet<String>, String> {
    if !valid_digest(digest) {
        return Err("Binance archived contract spec requires a lowercase SHA-256".into());
    }
    let metadata = path.symlink_metadata().map_err(|_| "Binance archived contract spec file missing")?;
    if !metadata.is_file() || metadata.len() > MAX_BYTES {
        return Err("Binance archived contract spec must be a bounded regular file".into());
    }
    let mut bytes = Vec::new();
    File::open(path).map_err(|_| "Binance archived contract spec open failed")?
        .take(MAX_BYTES + 1).read_to_end(&mut bytes)
        .map_err(|_| "Binance archived contract spec read failed")?;
    verify_bytes(&bytes, digest)
}

fn verify_bytes(bytes: &[u8], digest: &str) -> Result<BTreeSet<String>, String> {
    if bytes.len() as u64 > MAX_BYTES || format!("{:x}", Sha256::digest(bytes)) != digest {
        return Err("Binance archived contract spec SHA-256 mismatch".into());
    }
    let archive: Archive = serde_json::from_slice(bytes)
        .map_err(|e| format!("Binance archived contract spec invalid: {e}"))?;
    let source = reqwest::Url::parse(&archive.source_url)
        .map_err(|_| "Binance archived contract spec source URL invalid")?;
    let captured_at = chrono::DateTime::parse_from_rfc3339(&archive.captured_at)
        .map_err(|_| "Binance archived contract spec capture time invalid")?;
    if archive.schema_version != "binance_archived_contract_spec.v1"
        || source.scheme() != "https"
        || !matches!(source.host_str(), Some("fapi.binance.com" | "www.binance.com" | "data.binance.vision"))
        || !source.username().is_empty() || source.password().is_some()
        || source.query().is_some() || source.fragment().is_some()
        || captured_at > chrono::Utc::now() || archive.contracts.is_empty()
    {
        return Err("Binance archived contract spec provenance invalid".into());
    }
    let mut symbols = BTreeSet::new();
    for contract in archive.contracts {
        if !valid_symbol(&contract.symbol)
            || contract.contract_type != "PERPETUAL"
            || contract.quote_asset != "USDT" || contract.margin_asset != "USDT"
            || !positive_decimal(&contract.tick_size) || !positive_decimal(&contract.step_size)
            || !symbols.insert(contract.symbol)
        {
            return Err("Binance archived contract spec instrument mismatch or invalid filters".into());
        }
    }
    Ok(symbols)
}

pub(crate) fn verify_local(digest: &str, requested: &[String]) -> Result<BTreeSet<String>, String> {
    let symbols = match (
        std::env::var_os("LO2CIN4BT_BINANCE_CONTRACT_SPEC_PATH"),
        std::env::var("LO2CIN4BT_BINANCE_CONTRACT_SPEC_SHA256"),
    ) {
        (None, Err(std::env::VarError::NotPresent)) if digest == BUILTIN_SHA256 =>
            verify_bytes(BUILTIN_SPEC, BUILTIN_SHA256)?,
        (Some(path), Ok(pin)) if pin == digest => load(Path::new(&path), &pin)?,
        _ => return Err("Binance archived contract spec pin or override pair differs".into()),
    };
    if let Some(symbol) = requested.iter().find(|symbol| !symbols.contains(*symbol)) {
        return Err(format!("Binance archived contract spec does not include {symbol}"));
    }
    Ok(symbols)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::io::Write;

    #[test]
    fn builtin_archive_is_bound_to_its_pin() {
        let known = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "币安人生USDT"];
        let symbols = verify_bytes(BUILTIN_SPEC, BUILTIN_SHA256).unwrap();
        assert!(known.iter().all(|symbol| symbols.contains(*symbol)));
        assert!(verify_local(BUILTIN_SHA256, &["UNKNOWNUSDT".to_owned()]).is_err());
        assert!(!valid_symbol("../BTCUSDT"));
        assert!(!valid_symbol("btcUSDT"));
        assert!(verify_bytes(BUILTIN_SPEC, &"0".repeat(64)).is_err());
    }

    #[test]
    fn accepts_only_exact_archived_usdt_perpetual_spec() {
        let mut spec = json!({
            "schema_version":"binance_archived_contract_spec.v1",
            "source_url":"https://fapi.binance.com/fapi/v1/exchangeInfo",
            "captured_at":"2025-01-01T00:00:00Z",
            "contracts":[{"symbol":"EXAMPLEUSDT","contractType":"PERPETUAL",
                           "quoteAsset":"USDT","marginAsset":"USDT","tickSize":"0.10","stepSize":"0.001"}]
        });
        let mut file = tempfile::NamedTempFile::new().unwrap();
        let bytes = spec.to_string();
        file.write_all(bytes.as_bytes()).unwrap();
        let digest = format!("{:x}", Sha256::digest(bytes.as_bytes()));
        let symbols = load(file.path(), &digest).unwrap();
        assert!(symbols.contains("EXAMPLEUSDT"));
        assert!(!symbols.contains("OTHERUSDT"));
        assert!(load(file.path(), &"0".repeat(64)).unwrap_err().contains("SHA-256 mismatch"));
        assert!(load(&file.path().with_extension("missing"), &digest).unwrap_err().contains("missing"));
        spec["contracts"][0]["contractType"] = json!("CURRENT_QUARTER");
        let mut wrong = tempfile::NamedTempFile::new().unwrap();
        let bytes = spec.to_string();
        wrong.write_all(bytes.as_bytes()).unwrap();
        assert!(load(wrong.path(), &format!("{:x}", Sha256::digest(bytes))).is_err());
        assert!(!positive_decimal("0.00"));
        assert!(!positive_decimal("1e-3"));
    }
}
