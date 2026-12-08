use hyper::{header, HeaderMap, StatusCode};
use serde_json::Value;

use crate::gateway::{python_trim, GatewayResponse};
use crate::read_side::typed_error;

pub(crate) const PATH: &str = "/api/app/screenshots";
pub(crate) const VALIDATION_LIMIT: usize = 64 * 1024;

// The capture API takes result identities and a mosaic flag. Playwright
// produces the files using the product's versioned capture plan.
pub(crate) fn validate(
    headers: &HeaderMap,
    public_port: Option<u16>,
    bytes: &[u8],
) -> Option<GatewayResponse> {
    let unprocessable = || {
        typed_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "request_validation_failed",
            "Request payload does not match the API contract.",
        )
    };
    let invalid = |message| typed_error(StatusCode::BAD_REQUEST, "invalid_request", message);
    let value: Value = serde_json::from_slice(bytes).ok()?;
    let Some(body) = value.as_object() else {
        return unprocessable();
    };
    let (Some(run), Some(candidate)) = (
        body.get("run_id").and_then(Value::as_str),
        body.get("backtest_id").and_then(Value::as_str),
    ) else {
        return unprocessable();
    };
    if body
        .get("mosaic")
        .is_some_and(|value| !pydantic_bool(value))
    {
        return unprocessable();
    }
    let host = headers.get(header::HOST)?.to_str().ok()?;
    let authority = host.parse::<hyper::http::uri::Authority>().ok()?;
    if authority.port_u16().unwrap_or(80) != public_port? {
        return invalid(
            "Screenshot capture rejected: Host port does not match server listening port.",
        );
    }
    let run = python_trim(run);
    if run.is_empty()
        || !run
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
    {
        return invalid("run_id contains unsupported characters");
    }
    let candidate = python_trim(candidate);
    if candidate.is_empty() || candidate.chars().count() > 500 {
        return invalid("backtest_id is required");
    }
    None
}

fn pydantic_bool(value: &Value) -> bool {
    match value {
        Value::Bool(_) => true,
        Value::Number(value) => matches!(value.as_f64(), Some(0.0 | 1.0)),
        Value::String(value) => matches!(
            value.to_ascii_lowercase().as_str(),
            "0" | "1" | "off" | "on" | "f" | "t" | "false" | "true" | "n" | "y" | "no" | "yes"
        ),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

    #[tokio::test]
    async fn rejects_unsafe_identity_before_capture_and_matches_schema() {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, "127.0.0.1:2424".parse().unwrap());
        for (body, status, message) in [
            (
                r#"{"run_id":"../escape","backtest_id":"id"}"#,
                400,
                "run_id contains unsupported characters",
            ),
            (
                r#"{"run_id":"valid","backtest_id":"  "}"#,
                400,
                "backtest_id is required",
            ),
            (
                r#"{"run_id":"valid","backtest_id":"id","mosaic":"maybe"}"#,
                422,
                "Request payload does not match the API contract.",
            ),
            (
                r#"{"filename":"../a.png","data":"data:image/png,broken"}"#,
                422,
                "Request payload does not match the API contract.",
            ),
        ] {
            let response = validate(&headers, Some(2424), body.as_bytes()).unwrap();
            assert_eq!(response.status(), status);
            let value: Value =
                serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes())
                    .unwrap();
            assert_eq!(value["detail"], message);
        }
        assert!(validate(
            &headers,
            Some(2424),
            br#"{"run_id":"valid","backtest_id":"id","mosaic":"on"}"#
        )
        .is_none());
    }
}
