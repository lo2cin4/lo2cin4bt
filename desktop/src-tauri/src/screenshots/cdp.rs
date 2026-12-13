mod websocket;

use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use base64::prelude::*;
use reqwest::Url;
use serde_json::{json, Value};
use tokio::time::{sleep, timeout};

use super::browser::Browser;
use super::plan::{Capture, Outcome, Plan, Route};
use super::{png_dimensions, CaptureRequest, NATIVE_ONLY};
use websocket::Socket;

pub(super) const WIDTH: u64 = 1920;
pub(super) const HEIGHT: u64 = 1080;
const PAGE_TIMEOUT: Duration = Duration::from_secs(30);
const CAPTURE_STYLE: &str = r#"(() => {
    const style = document.createElement('style');
    style.textContent = '.workbench-chrome { visibility: hidden } * { scroll-behavior: auto !important; }';
    document.documentElement.append(style);
})()"#;
const SECTION_STATE: &str = include_str!("section_state.js");

pub(super) fn matches_clip(png: &[u8], clip: &Value) -> bool {
    png_dimensions(png).is_some_and(|(width, height)| {
        clip["width"].as_u64() == Some(width)
            && clip["height"].as_u64() == Some(height)
            && clip["scale"] == 1
    })
}

pub(super) async fn capture(
    executable: &Path,
    address: SocketAddr,
    token: &str,
    request: &CaptureRequest,
    plan: &Plan,
    directory: &Path,
) -> io::Result<Vec<Outcome>> {
    // Use the bound address in place of the caller's Host header.
    let origin = Url::parse(&format!("http://{address}")).map_err(io::Error::other)?;
    let (browser, mut page) =
        match launch(executable, &origin, token, true).await {
            Ok(browser) => browser,
            // A Windows host can reject Chromium's nested renderer sandbox jobs.
            // The fallback still runs in our kill-on-close job with a private
            // profile and intercepts every page request at the loopback origin.
            Err(error) if cfg!(windows) => launch(executable, &origin, token, false)
                .await
                .map_err(|fallback| {
                    io::Error::other(format!("{error}; isolated browser retry: {fallback}"))
                })?,
            Err(error) => return Err(error),
        };
    let mut route = None;
    let mut url = String::new();
    let mut result = Vec::with_capacity(plan.captures.len());
    for capture in &plan.captures {
        if route != Some(capture.route) {
            url = route_url(&origin, capture.route, request);
            page.navigate(&url)
                .await
                .map_err(|error| browser.diagnostic(capture.route.path(), error))?;
            route = Some(capture.route);
        }
        let outcome = page
            .section(&url, request, capture)
            .await
            .map_err(|error| {
                browser.diagnostic(&format!("Unable to capture {}", capture.filename), error)
            })?;
        match outcome {
            Section::Png(png) => {
                use tokio::io::AsyncWriteExt;
                let mut file =
                    tokio::fs::File::create_new(directory.join(&capture.filename)).await?;
                file.write_all(&png).await?;
                file.sync_all().await?;
                result.push(Outcome::Captured);
            }
            Section::Skipped(reason) => result.push(Outcome::Skipped(reason)),
        }
    }
    // Allow Chromium to clean its profile before the job guard reaps anything
    // left. CDP may close the socket as soon as it accepts Browser.close.
    let _ = timeout(
        Duration::from_secs(2),
        page.call("Browser.close", json!({}), false),
    )
    .await;
    Ok(result)
}

async fn launch(
    executable: &Path,
    origin: &Url,
    token: &str,
    sandboxed: bool,
) -> io::Result<(Browser, Page)> {
    let browser = Browser::launch(executable, sandboxed)?;
    let (debug_port, path) = browser
        .endpoint()
        .await
        .map_err(|error| browser.diagnostic("Launch browser DevTools", error))?;
    let page = timeout(
        Duration::from_secs(8),
        Page::attach(debug_port, &path, origin, token),
    )
    .await;
    match page {
        Ok(Ok(page)) => Ok((browser, page)),
        failure => {
            let error = match failure {
                Ok(Err(error)) => error,
                _ => io::Error::other("Browser tab did not start"),
            };
            let error = browser.diagnostic("Attach to browser DevTools", error);
            // The browser can still respond even if its renderer did not
            // start. Give it a chance to close the private profile cleanly.
            let _ = timeout(Duration::from_secs(2), async {
                let mut socket = Socket::connect(debug_port, &path).await?;
                socket
                    .send_text(br#"{"id":1,"method":"Browser.close"}"#)
                    .await?;
                socket.receive_text().await
            })
            .await;
            Err(error)
        }
    }
}

fn route_url(origin: &Url, route: Route, request: &CaptureRequest) -> String {
    let mosaic = if request.mosaic { "1" } else { "0" };
    let mut url = origin.clone();
    url.set_path(route.path());
    url.query_pairs_mut()
        .append_pair("runId", &request.run)
        .append_pair("backtestId", &request.candidate)
        .append_pair("captureMosaic", mosaic)
        .append_pair("captureScreenshot", "1");
    url.into()
}

#[cfg(test)]
#[test]
fn route_keeps_the_loopback_listener_and_encodes_capture_identity() {
    let origin = Url::parse("http://[::1]:49152").unwrap();
    let request = CaptureRequest {
        run: "run".into(),
        candidate: "example:single_backtest:fixed".into(),
        mosaic: true,
    };
    let url = Url::parse(&route_url(&origin, Route::Backtest, &request)).unwrap();
    assert_eq!(url.origin(), origin.origin());
    assert_eq!(url.path(), "/metrics/backtests");
    assert!(url
        .query_pairs()
        .any(|(key, value)| key == "backtestId" && value == request.candidate));
    assert!(url
        .query_pairs()
        .any(|(key, value)| key == "captureMosaic" && value == "1"));
}

struct Page {
    socket: Socket,
    session: Option<String>,
    id: u64,
    origin: Url,
}

enum Section {
    Png(Vec<u8>),
    Skipped(String),
}

impl Page {
    async fn attach(port: u16, path: &str, origin: &Url, token: &str) -> io::Result<Self> {
        let mut page = Self {
            socket: Socket::connect(port, path).await?,
            session: None,
            id: 0,
            origin: origin.clone(),
        };
        let targets = page.call("Target.getTargets", json!({}), false).await?;
        let target = targets["targetInfos"]
            .as_array()
            .and_then(|targets| {
                targets
                    .iter()
                    .find(|target| target["type"] == "page" && target["url"] == "about:blank")
            })
            .and_then(|target| target["targetId"].as_str())
            .ok_or_else(|| io::Error::other("No blank screenshot tab was opened"))?;
        let session = page
            .call(
                "Target.attachToTarget",
                json!({"targetId": target, "flatten": true}),
                false,
            )
            .await?;
        page.session = Some(
            session["sessionId"]
                .as_str()
                .ok_or_else(|| io::Error::other("CDP did not attach the screenshot tab"))?
                .to_owned(),
        );
        page.send("Page.enable", json!({})).await?;
        page.send("Network.enable", json!({})).await?;
        page.send(
            "Network.setExtraHTTPHeaders",
            json!({"headers": {NATIVE_ONLY: token}}),
        )
        .await?;
        page.send("Fetch.enable", json!({"patterns": [{"urlPattern": "*"}]}))
            .await?;
        page.viewport(HEIGHT).await?;
        Ok(page)
    }

    async fn call(&mut self, method: &str, params: Value, tab: bool) -> io::Result<Value> {
        self.id += 1;
        let id = self.id;
        let mut command = json!({"id": id, "method": method, "params": params});
        if tab {
            command["sessionId"] = json!(self.session);
        }
        let cdp_error = |error| io::Error::other(format!("{method}: {error}"));
        self.socket
            .send_text(&serde_json::to_vec(&command)?)
            .await
            .map_err(cdp_error)?;
        loop {
            let mut response: Value =
                serde_json::from_slice(&self.socket.receive_text().await.map_err(cdp_error)?)?;
            if response["id"].as_u64() != Some(id) {
                if response["method"] == "Inspector.targetCrashed" {
                    return Err(io::Error::other("The screenshot tab crashed"));
                }
                if response["method"] == "Fetch.requestPaused" {
                    self.continue_request(&response["params"]).await?;
                }
                continue;
            }
            if let Some(error) = response.get("error") {
                return Err(io::Error::other(format!("{method}: {error}")));
            }
            return Ok(response["result"].take());
        }
    }

    async fn continue_request(&mut self, params: &Value) -> io::Result<()> {
        let url = params["request"]["url"]
            .as_str()
            .and_then(|value| Url::parse(value).ok());
        let safe_method = matches!(params["request"]["method"].as_str(), Some("GET" | "HEAD"));
        let allowed = safe_method
            && url.is_some_and(|url| match url.scheme() {
                "http" => url.origin() == self.origin.origin(),
                "data" | "blob" => true,
                _ => false,
            });
        self.id += 1;
        let (method, payload) = if allowed {
            (
                "Fetch.continueRequest",
                json!({"requestId": params["requestId"]}),
            )
        } else {
            (
                "Fetch.failRequest",
                json!({"requestId": params["requestId"], "errorReason": "BlockedByClient"}),
            )
        };
        let command =
            json!({"id": self.id, "sessionId": self.session, "method": method, "params": payload});
        self.socket.send_text(&serde_json::to_vec(&command)?).await
    }

    async fn send(&mut self, method: &str, params: Value) -> io::Result<Value> {
        timeout(PAGE_TIMEOUT, self.call(method, params, true)).await?
    }

    async fn viewport(&mut self, height: u64) -> io::Result<()> {
        self.send(
            "Emulation.setDeviceMetricsOverride",
            json!({
                "width": WIDTH, "height": height, "deviceScaleFactor": 1, "mobile": false,
            }),
        )
        .await?;
        Ok(())
    }

    async fn evaluate(&mut self, expression: String) -> io::Result<Value> {
        let mut result = self
            .send(
                "Runtime.evaluate",
                json!({
                    "expression": expression, "returnByValue": true, "awaitPromise": true,
                }),
            )
            .await?;
        if let Some(error) = result.get("exceptionDetails") {
            return Err(io::Error::other(format!(
                "Screenshot page evaluation failed: {error}"
            )));
        }
        Ok(result["result"]["value"].take())
    }

    async fn navigate(&mut self, url: &str) -> io::Result<()> {
        let result = self.send("Page.navigate", json!({"url": url})).await?;
        if let Some(error) = result["errorText"].as_str() {
            return Err(io::Error::other(format!(
                "Screenshot page navigation failed: {error}"
            )));
        }
        timeout(PAGE_TIMEOUT, async {
            let ready = format!(
                "location.href === {} && document.readyState !== 'loading'",
                json!(url)
            );
            loop {
                if self.evaluate(ready.clone()).await? == true {
                    self.evaluate(CAPTURE_STYLE.to_owned()).await?;
                    return Ok(());
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await?
    }

    async fn ready(
        &mut self,
        url: &str,
        request: &CaptureRequest,
        capture: &Capture,
        mode: &str,
    ) -> io::Result<Value> {
        let args = json!({
            "url": url, "run": request.run, "candidate": request.candidate, "id": capture.sections[0],
            "perpetual": capture.required.is_some(), "mode": mode,
        });
        let expression = format!("({SECTION_STATE})({args})");
        timeout(PAGE_TIMEOUT, async {
            loop {
                let state = self.evaluate(expression.clone()).await?;
                if state["state"] == "error" {
                    return Err(io::Error::other(format!(
                        "Screenshot section error: {}",
                        state["reason"]
                    )));
                }
                if !state.is_null() {
                    return Ok(state);
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .map_err(|_| {
            io::Error::other(format!(
                "Section {} did not become ready",
                capture.sections[0]
            ))
        })?
    }

    async fn section(
        &mut self,
        url: &str,
        request: &CaptureRequest,
        capture: &Capture,
    ) -> io::Result<Section> {
        let state = self.ready(url, request, capture, "measure").await?;
        if state["state"] == "unavailable" {
            let reason = state["reason"].as_str().unwrap_or_default();
            if capture.required == Some(false) {
                return Ok(Section::Skipped(reason.to_owned()));
            }
            return Err(io::Error::other(format!(
                "Required screenshot is unavailable: {reason}"
            )));
        }
        let height = state["height"]
            .as_u64()
            .ok_or_else(|| io::Error::other("Invalid screenshot section height"))?;
        let viewport = height.saturating_add(64).max(HEIGHT);
        if viewport > 32_000 {
            return Err(io::Error::other(format!(
                "Screenshot section is too tall for a single render pass: {height}px"
            )));
        }
        if viewport > HEIGHT {
            self.viewport(viewport).await?;
        }
        let bounds = self.ready(url, request, capture, "clip").await?;
        if bounds["state"] != "ready" {
            return Err(io::Error::other(
                "Screenshot section state changed before capture",
            ));
        }
        let result = self
            .send(
                "Page.captureScreenshot",
                json!({
                    "format": "png", "fromSurface": true, "captureBeyondViewport": true,
                    "clip": bounds["clip"],
                }),
            )
            .await?;
        let png = result["data"]
            .as_str()
            .and_then(|encoded| BASE64_STANDARD.decode(encoded).ok())
            .filter(|png| matches_clip(png, &bounds["clip"]))
            .ok_or_else(|| io::Error::other("Chromium returned an invalid screenshot PNG"))?;
        if capture.required.is_some()
            && self.ready(url, request, capture, "measure").await?["state"] != "ready"
        {
            return Err(io::Error::other(
                "Screenshot section state changed during capture",
            ));
        }
        if viewport > HEIGHT {
            self.viewport(HEIGHT).await?;
        }
        Ok(Section::Png(png))
    }
}
