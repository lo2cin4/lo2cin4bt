use std::{cmp::Reverse, collections::BTreeMap, sync::OnceLock, time::Duration};

use chrono::DateTime;
use hyper::StatusCode;
use regex::Regex;
use reqwest::{header, Client, Url};
use serde::Serialize;
use serde_json::{json, Map, Value};

use super::{contract, Config, Error, Preset};

pub(super) struct ProviderRequest {
    pub(super) url: Url,
    pub(super) headers: header::HeaderMap,
    pub(super) payload: Value,
}

pub(super) struct ToolCall {
    pub(super) id: String,
    pub(super) name: String,
    pub(super) arguments: Map<String, Value>,
}

pub(super) struct Completion {
    pub(super) text: String,
    pub(super) assistant: Value,
    pub(super) calls: Vec<ToolCall>,
}

pub(super) fn validate_base_url(base: &str) -> Result<&str, Error> {
    let base = base.trim().trim_end_matches('/');
    if (base.starts_with("http://") || base.starts_with("https://"))
        && !base.contains(|ch: char| ch.is_whitespace() || ch.is_control() || ch == '\\')
    {
        if let Ok(url) = Url::parse(base) {
            if url.host().is_some()
                && !url.cannot_be_a_base()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
                && !base.split_once("://").is_some_and(|(_, rest)| {
                    let authority = rest.split('/').next().unwrap_or_default();
                    authority.is_empty() || authority.contains('@')
                })
            {
                return Ok(base);
            }
        }
    }
    Err(Error::bad(
        "Base URL must be a valid http:// or https:// endpoint.",
    ))
}

fn header_key(value: &str) -> Result<header::HeaderValue, Error> {
    let mut header = header::HeaderValue::from_str(value)
        .map_err(|_| Error::bad("API key contains invalid HTTP header characters."))?;
    header.set_sensitive(true);
    Ok(header)
}

#[derive(Serialize)]
pub(super) struct Model {
    pub(super) id: String,
    pub(super) label: String,
}

fn model_recency(row: &Value) -> i64 {
    row["created"]
        .as_i64()
        .filter(|&stamp| stamp > 0)
        .or_else(|| {
            ["created_at", "modified_at"].into_iter().find_map(|field| {
                let stamp = DateTime::parse_from_rfc3339(row[field].as_str()?).ok()?;
                Some(stamp.timestamp())
            })
        })
        .unwrap_or_default()
}

fn model_rank(id: &str, row: &Value) -> (bool, bool, Reverse<i64>, Reverse<[u16; 3]>) {
    static UTILITY: OnceLock<Regex> = OnceLock::new();
    static COMPACT: OnceLock<Regex> = OnceLock::new();
    static VERSION: OnceLock<Regex> = OnceLock::new();
    let utility = UTILITY.get_or_init(|| {
        Regex::new(concat!(
            r"(?-u:\b)(?:embed|embeddings?|whisper|tts|dall-e|dalle|moderation|audio|realtime|",
            r"transcrib(?:e|er)|transcription|image|rerank(?:er)?)(?-u:\b)"
        ))
        .unwrap()
    });
    let compact =
        COMPACT.get_or_init(|| Regex::new(r"(?-u:\b)(?:mini|nano|lite|haiku)(?-u:\b)").unwrap());
    let version_pattern = VERSION.get_or_init(|| Regex::new(r"[0-9]+(?:[.-][0-9]+)*").unwrap());
    let name = id.rsplit('/').next().unwrap_or(id).to_lowercase();
    let family = name.split(':').next().unwrap_or(&name);
    let mut version = [0; 3];
    if let Some(found) = version_pattern.find(family) {
        for (slot, part) in version.iter_mut().zip(found.as_str().split(['.', '-'])) {
            if part.len() > 3 {
                break; // A date stamp or catalog serial number.
            }
            *slot = part.parse().unwrap_or_default();
        }
    }
    (
        utility.is_match(&name),
        compact.is_match(&name),
        Reverse(model_recency(row)),
        Reverse(version),
    )
}

pub(super) fn parse_models(
    preset: &Preset,
    payload: &Value,
    tags: bool,
    key: Option<&str>,
) -> Result<Vec<Model>, Error> {
    let (field, id_field) = if tags {
        ("models", "name")
    } else {
        ("data", "id")
    };
    let rows = payload[field].as_array().ok_or_else(model_error)?;
    let mut catalog = BTreeMap::new();
    for row in rows {
        let clean = |value: &Value| {
            value
                .as_str()
                .map(str::trim)
                .filter(|text| {
                    !text.is_empty()
                        && text.chars().count() <= 256
                        && !text.chars().any(char::is_control)
                        && !key.is_some_and(|key| text.contains(key))
                })
                .map(str::to_owned)
        };
        if let Some(id) = clean(&row[id_field]) {
            let label = preset
                .anthropic()
                .then(|| clean(&row["display_name"]))
                .flatten();
            catalog
                .entry(id.clone())
                .or_insert_with(|| (label.unwrap_or(id), row));
        }
    }
    let mut ranked: Vec<_> = catalog.into_iter().collect();
    ranked.sort_by_cached_key(|(id, (_, row))| model_rank(id, row));
    Ok(ranked
        .into_iter()
        .take(200)
        .map(|(id, (label, _))| Model { id, label })
        .collect())
}

fn model_error() -> Error {
    Error::upstream("Could not load the provider's model list.")
}

pub(super) async fn models(
    client: &Client,
    preset: &Preset,
    base: &str,
    key: Option<&str>,
) -> Result<Vec<Model>, Error> {
    let mut headers = header::HeaderMap::new();
    headers.insert(
        header::ACCEPT,
        header::HeaderValue::from_static("application/json"),
    );
    if preset.anthropic() {
        if let Some(key) = key {
            headers.insert("x-api-key", header_key(key)?);
        }
        headers.insert(
            "anthropic-version",
            header::HeaderValue::from_static("2023-06-01"),
        );
    } else if let Some(key) = key {
        headers.insert(header::AUTHORIZATION, header_key(&format!("Bearer {key}"))?);
    }
    let fetch = |url: String, tags, seconds| {
        let headers = headers.clone();
        async move {
            let mut response = client
                .get(url)
                .headers(headers)
                .timeout(Duration::from_secs(seconds))
                .send()
                .await
                .map_err(|_| model_error())?;
            if !response.status().is_success() {
                return Err(model_error());
            }
            let mut body = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(|_| model_error())? {
                if body.len() + chunk.len() > 2 * 1024 * 1024 {
                    return Err(model_error());
                }
                body.extend_from_slice(&chunk);
            }
            let payload = serde_json::from_slice(&body).map_err(|_| model_error())?;
            parse_models(preset, &payload, tags, key)
        }
    };
    let base = if preset.anthropic() {
        base.strip_suffix("/messages").unwrap_or(base)
    } else {
        base
    };
    let models_url = if preset.anthropic() && base == preset.default_base_url {
        format!("{base}/v1/models")
    } else {
        format!("{base}/models")
    };
    if preset.id == "ollama" {
        let origin = base.strip_suffix("/v1").unwrap_or(base);
        if let Ok(models) = fetch(format!("{origin}/api/tags"), true, 5).await {
            return Ok(models);
        }
        return fetch(models_url, false, 5).await;
    }
    fetch(models_url, false, 10).await
}

pub(super) fn request(
    config: &Config,
    preset: &Preset,
    key: Option<&str>,
    system: &str,
    messages: &[Value],
    chat: bool,
) -> Result<ProviderRequest, Error> {
    let base = validate_base_url(&config.base_url)?;
    let mut headers = header::HeaderMap::new();
    headers.insert(
        header::ACCEPT,
        header::HeaderValue::from_static("application/json"),
    );
    let temperature = if chat { config.temperature } else { 0.0 };
    let (endpoint, mut payload) = if preset.anthropic() {
        let key = key.ok_or_else(|| Error::bad("Anthropic requires an API key."))?;
        headers.insert("x-api-key", header_key(key)?);
        headers.insert(
            "anthropic-version",
            header::HeaderValue::from_static("2023-06-01"),
        );
        let endpoint = if base.ends_with("/v1/messages") {
            base.to_owned()
        } else {
            format!("{base}/v1/messages")
        };
        (
            endpoint,
            json!({
                "model": config.model, "max_tokens": 2048, "system": system,
                "messages": messages, "temperature": temperature,
            }),
        )
    } else {
        if let Some(key) = key {
            headers.insert(header::AUTHORIZATION, header_key(&format!("Bearer {key}"))?);
        }
        if preset.id == "openrouter" {
            headers.insert(
                "http-referer",
                header::HeaderValue::from_static("https://github.com/lo2cin4/lo2cin4bt"),
            );
            headers.insert(
                "x-title",
                header::HeaderValue::from_static("lo2cin4bt Workbench"),
            );
        }
        let mut conversation = vec![json!({"role":"system", "content":system})];
        conversation.extend_from_slice(messages);
        (
            format!("{base}/chat/completions"),
            json!({
                "model": config.model, "messages": conversation, "temperature": temperature,
            }),
        )
    };
    if chat {
        payload["tools"] = Value::Array(contract().tools.iter().map(|tool| {
            if preset.anthropic() {
                json!({"name": tool["name"], "description": tool["description"], "input_schema": tool["inputSchema"]})
            } else {
                json!({"type": "function", "function": {
                    "name": tool["name"], "description": tool["description"], "parameters": tool["inputSchema"],
                }})
            }
        }).collect());
        if !preset.anthropic() {
            payload["tool_choice"] = json!("auto");
        }
    }
    let url = Url::parse(&endpoint)
        .map_err(|_| Error::bad("Base URL must be a valid http:// or https:// endpoint."))?;
    Ok(ProviderRequest {
        url,
        headers,
        payload,
    })
}

pub(super) fn client() -> Result<Client, Error> {
    // reqwest's rustls-no-provider feature uses the installed crypto provider.
    let _ = rustls::crypto::ring::default_provider().install_default();
    Client::builder()
        .timeout(Duration::from_secs(75))
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(concat!("lo2cin4bt/", env!("CARGO_PKG_VERSION"), " (byok-copilot)"))
        .build()
        .map_err(|_| Error::upstream("Could not initialize the provider HTTP client."))
}

pub(super) async fn send(client: Client, request: ProviderRequest) -> Result<Value, Error> {
    let endpoint = request.url.as_str().to_owned();
    let http_error = |error: reqwest::Error| {
        if error.is_timeout() {
            Error(
                StatusCode::GATEWAY_TIMEOUT,
                "Provider request timed out after 75s.".into(),
            )
        } else {
            Error::upstream(format!(
                "Could not reach provider endpoint ({endpoint}): {}",
                error.without_url()
            ))
        }
    };
    let response = client
        .post(request.url)
        .headers(request.headers)
        .json(&request.payload)
        .send()
        .await
        .map_err(http_error)?;
    let status = response.status();
    let body = response.bytes().await.map_err(http_error)?;
    if !status.is_success() {
        let preview: String = String::from_utf8_lossy(&body).chars().take(320).collect();
        return Err(Error(
            if status.is_server_error() {
                StatusCode::BAD_GATEWAY
            } else {
                StatusCode::BAD_REQUEST
            },
            format!("Provider HTTP {}: {preview}", status.as_u16()),
        ));
    }
    let value: Value = serde_json::from_slice(&body)
        .map_err(|_| Error::upstream("Provider returned non-JSON response."))?;
    if !value.is_object() {
        return Err(Error::upstream(
            "Provider returned unexpected payload shape.",
        ));
    }
    Ok(value)
}

fn parse_call(name: &Value, id: &Value, args: &Value, fallback: String) -> Option<ToolCall> {
    let name = name.as_str()?.trim();
    if name.is_empty() {
        return None;
    }
    let arguments = if let Some(text) = args.as_str() {
        serde_json::from_str(text).unwrap_or_default()
    } else {
        args.as_object().cloned().unwrap_or_default()
    };
    Some(ToolCall {
        id: id
            .as_str()
            .filter(|id| !id.is_empty())
            .map_or(fallback, str::to_owned),
        name: name.to_owned(),
        arguments,
    })
}

pub(super) fn normalize(preset: &Preset, data: Value) -> Result<Completion, Error> {
    if preset.anthropic() {
        let blocks = data["content"]
            .as_array()
            .ok_or_else(|| Error::upstream("Anthropic response missing content blocks."))?;
        let mut text = Vec::new();
        let mut calls = Vec::new();
        for (index, block) in blocks.iter().enumerate() {
            match block["type"].as_str() {
                Some("text") => {
                    if let Some(part) = block["text"]
                        .as_str()
                        .filter(|part| !part.trim().is_empty())
                    {
                        text.push(part);
                    }
                }
                Some("tool_use") => calls.extend(parse_call(
                    &block["name"],
                    &block["id"],
                    &block["input"],
                    format!("toolu_{index}"),
                )),
                _ => {}
            }
        }
        return Ok(Completion {
            text: text.join("\n").trim().into(),
            assistant: json!({"role": "assistant", "content": blocks}),
            calls,
        });
    }

    let choice = data["choices"]
        .as_array()
        .and_then(|choices| choices.first())
        .ok_or_else(|| Error::upstream("Provider response missing choices."))?;
    let message = &choice["message"];
    if !message.is_object() {
        return Err(Error::upstream("Provider response missing message object."));
    }
    let calls = message["tool_calls"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .filter_map(|(index, item)| {
            parse_call(
                &item["function"]["name"],
                &item["id"],
                &item["function"]["arguments"],
                format!("call_{index}"),
            )
        })
        .collect();
    Ok(Completion {
        text: message["content"]
            .as_str()
            .unwrap_or_default()
            .trim()
            .into(),
        assistant: message.clone(),
        calls,
    })
}
