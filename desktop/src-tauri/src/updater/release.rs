use super::{invalid, VERSION};
use reqwest::{redirect, Client, Url};
use semver::Version;
use serde::{Deserialize, Serialize};
use std::{io, time::Duration};

const API: &str = "https://api.github.com/repos/lo2cin4/lo2cin4bt/releases/latest";

#[derive(Deserialize)]
struct GithubRelease {
    tag_name: String,
    html_url: String,
    body: Option<String>,
    assets: Vec<Asset>,
}

#[derive(Deserialize)]
struct Asset {
    name: String,
    browser_download_url: String,
}

#[derive(Serialize)]
pub(super) struct Release {
    status: &'static str,
    current_version: &'static str,
    pub latest_version: String,
    pub update_available: bool,
    release_url: String,
    release_notes: String,
    pub zip_asset_url: Option<String>,
    pub sha256_asset_url: Option<String>,
}

pub(super) fn archive_name(version: &str, os: &str, arch: &str) -> io::Result<String> {
    let platform = match (os, arch) {
        ("windows", "x86_64") => "windows-x64",
        ("macos", "aarch64") => "macos-arm64",
        ("macos", "x86_64") => "macos-x64",
        _ => return Err(invalid("Unsupported portable platform")),
    };
    Ok(format!("lo2cin4bt-v{version}-{platform}.zip"))
}

fn newer(tag: &str, current: &str) -> io::Result<bool> {
    let parse = |v: &str| Version::parse(v).map_err(|_| invalid("Invalid release version"));
    Ok(parse(tag)?.cmp_precedence(&parse(current)?).is_gt())
}

fn allowed(url: &Url, loopback: bool) -> bool {
    if !url.username().is_empty() || url.password().is_some() || url.fragment().is_some() {
        return false;
    }
    match (url.scheme(), url.host_str(), url.port()) {
        (
            "https",
            Some(
                "github.com"
                | "objects.githubusercontent.com"
                | "release-assets.githubusercontent.com",
            ),
            None,
        ) => true,
        ("http", Some("127.0.0.1"), Some(1..)) => loopback,
        _ => false,
    }
}

pub(super) struct Source {
    api: String,
    loopback: bool,
    client: Client,
}

impl Source {
    pub fn new(endpoint: Option<String>) -> io::Result<Self> {
        let loopback = endpoint.is_some();
        let api = endpoint.unwrap_or_else(|| API.into());
        if api != API && !Url::parse(&api).is_ok_and(|u| allowed(&u, loopback)) {
            return Err(invalid("Untrusted release endpoint"));
        }
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = Client::builder()
            .user_agent(concat!("lo2cin4bt/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(Duration::from_secs(5))
            .redirect(redirect::Policy::custom(move |attempt| {
                if attempt.previous().len() <= 5 && allowed(attempt.url(), loopback) {
                    attempt.follow()
                } else {
                    attempt.stop()
                }
            }))
            .build()
            .map_err(io::Error::other)?;
        Ok(Self {
            api,
            loopback,
            client,
        })
    }

    pub async fn download(&self, url: &str, limit: usize, seconds: u64) -> io::Result<Vec<u8>> {
        let mut res = self
            .client
            .get(url)
            .timeout(Duration::from_secs(seconds))
            .send()
            .await
            .map_err(|_| invalid("Release service unavailable"))?;
        if res.status() != reqwest::StatusCode::OK {
            return Err(invalid("Release download failed or redirect was blocked"));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = res
            .chunk()
            .await
            .map_err(|_| invalid("Incomplete download"))?
        {
            if chunk.len() > limit - bytes.len() {
                return Err(invalid("Release download too large"));
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }

    pub async fn latest(&self) -> io::Result<Release> {
        let raw = self.download(&self.api, 2 * 1024 * 1024, 10).await?;
        let release: GithubRelease = serde_json::from_slice(&raw)?;
        self.select(release, std::env::consts::OS, std::env::consts::ARCH)
    }

    fn select(&self, release: GithubRelease, os: &str, arch: &str) -> io::Result<Release> {
        let tag = release
            .tag_name
            .strip_prefix('v')
            .unwrap_or(&release.tag_name);
        let update_available = newer(tag, VERSION)?;
        let zip = archive_name(tag, os, arch)?;
        let trusted = |s: &str| {
            if !Url::parse(s).is_ok_and(|u| allowed(&u, self.loopback)) {
                return Err(invalid("Untrusted release URL"));
            }
            Ok(s.to_owned())
        };
        let asset = |name: &str| {
            let mut matches = release.assets.iter().filter(|a| a.name == name);
            let found = matches
                .next()
                .map(|a| trusted(&a.browser_download_url))
                .transpose()?;
            if matches.next().is_some() {
                return Err(invalid("Ambiguous release assets"));
            }
            Ok(found)
        };
        Ok(Release {
            status: "ok",
            current_version: VERSION,
            latest_version: tag.to_owned(),
            update_available,
            release_url: trusted(&release.html_url)?,
            release_notes: release.body.unwrap_or_default(),
            zip_asset_url: asset(&zip)?,
            sha256_asset_url: asset(&format!("{zip}.sha256"))?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selects_only_the_matching_zip_and_checksum() {
        let platforms = [
            ("windows", "x86_64", "windows-x64"),
            ("macos", "aarch64", "macos-arm64"),
            ("macos", "x86_64", "macos-x64"),
        ];
        let source = Source::new(None).unwrap();
        for (os, arch, expected) in platforms {
            let mut assets = Vec::new();
            for (_, _, platform) in platforms {
                for suffix in ["", ".sha256"] {
                    let name = format!("lo2cin4bt-v3.1.0-{platform}.zip{suffix}");
                    assets.push(Asset {
                        browser_download_url: format!("https://github.com/{name}"),
                        name,
                    });
                }
            }
            let release = GithubRelease {
                tag_name: "v3.1.0".into(),
                html_url: "https://github.com/release".into(),
                body: None,
                assets,
            };
            let selected = source.select(release, os, arch).unwrap();
            let url = format!("https://github.com/lo2cin4bt-v3.1.0-{expected}.zip");
            assert_eq!(selected.sha256_asset_url, Some(format!("{url}.sha256")));
            assert_eq!(selected.zip_asset_url, Some(url));
        }
        assert!(archive_name("3.1.0", "windows", "aarch64").is_err());
    }

    #[test]
    fn versions_follow_semver_precedence() {
        assert!(newer("3.0.0", "2.5.0").unwrap());
        assert!(!newer("3.0.0", "3.0.0").unwrap());
        assert!(!newer("3.0.0-rc.1", "3.0.0").unwrap());
        assert!(newer("3.0.0-rc.10", "3.0.0-rc.2").unwrap());
        assert!(newer("3.0.0", "3.0.0-beta").unwrap());
        assert!(!newer("3.0.0+build", "3.0.0").unwrap());
        assert!(newer("3.0", "2.0.0").is_err());
    }

    #[test]
    fn assets_and_redirects_have_exact_origins() {
        for url in [
            "https://github.com/a",
            "https://objects.githubusercontent.com/a",
        ] {
            assert!(allowed(&Url::parse(url).unwrap(), false));
        }
        for url in [
            "https://github.com.attacker.org/a",
            "https://github.com@attacker.org/a",
            "https://user@github.com/",
            "https://github.com:444/",
            "http://github.com/",
            "http://localhost:2424/",
            "http://127.0.0.1/",
            "file:///tmp/z",
        ] {
            assert!(!allowed(&Url::parse(url).unwrap(), true));
        }
        let test = Url::parse("http://127.0.0.1:1234/test").unwrap();
        assert!(!allowed(&test, false));
        assert!(allowed(&test, true));
    }
}
