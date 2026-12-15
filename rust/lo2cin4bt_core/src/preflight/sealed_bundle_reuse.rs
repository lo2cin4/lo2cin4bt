use super::{Deserialize, Diagnostic, Serialize, Value};

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SealedBundleReuse {
    pub source_run_id: String,
    pub bundle_id: String,
    pub content_hash: String,
}

impl SealedBundleReuse {
    pub(crate) fn parse(options: &Value) -> Result<Option<Self>, Diagnostic> {
        let Some(raw) = options.get("sealed_bundle_reuse") else {
            return Ok(None);
        };
        let invalid = |reason: &str| {
            Diagnostic::new(
                "invalid_sealed_bundle_reuse",
                "data.sealed_bundle_reuse",
                reason,
            )
        };
        if !raw.is_object() {
            return Err(invalid(
                "Expected an object with source_run_id, bundle_id and content_hash",
            ));
        }
        let pin: Self = serde_json::from_value(raw.clone()).map_err(|e| invalid(&e.to_string()))?;
        let id = &pin.source_run_id;
        if !(1..=80).contains(&id.len())
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
            || !crate::saved_result_path::relative_path(id)
        {
            return Err(invalid("Invalid or reserved source_run_id"));
        }
        let sha256 = |s: &str| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        };
        if !sha256(&pin.content_hash) {
            return Err(invalid(
                "content_hash must be 64 lowercase hexadecimal digits",
            ));
        }
        let suffix = pin
            .bundle_id
            .strip_prefix("mdbv3-sha256-")
            .filter(|s| sha256(s))
            .ok_or_else(|| invalid("Invalid MDBv3 bundle_id"))?;
        if suffix != pin.content_hash {
            return Err(invalid("content_hash does not match the bundle_id suffix"));
        }
        Ok(Some(pin))
    }
}
