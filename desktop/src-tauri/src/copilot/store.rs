use std::env;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Serialize;
use serde_json::{json, Map, Value};

use super::{contract, Config};

const PRIVATE_FILE: &str = "file_0600_b64_v1";
#[cfg(windows)]
const DPAPI: &str = "win32_dpapi_v1";

pub(super) struct Store {
    pub(super) dir: PathBuf,
}

impl Default for Store {
    fn default() -> Self {
        if let Ok(override_dir) = env::var("LO2CIN4BT_COPILOT_CONFIG_DIR") {
            if !override_dir.trim().is_empty() {
                return Self {
                    dir: override_dir.trim().into(),
                };
            }
        }
        #[allow(deprecated)]
        let home = env::home_dir().unwrap_or_else(env::temp_dir);
        let base = if cfg!(windows) {
            config_base("APPDATA", home.join("AppData/Roaming"))
        } else if cfg!(target_os = "macos") {
            home.join("Library/Application Support")
        } else {
            config_base("XDG_CONFIG_HOME", home.join(".config"))
        };
        Self {
            dir: base.join("lo2cin4bt"),
        }
    }
}

fn config_base(name: &str, fallback: PathBuf) -> PathBuf {
    env::var_os(name)
        .filter(|value| !value.is_empty())
        .map_or(fallback, PathBuf::from)
}

fn read_json(path: &Path) -> Option<Value> {
    serde_json::from_slice(&fs::read(path).ok()?).ok()
}

impl Store {
    pub(super) fn config(&self) -> Config {
        let raw = read_json(&self.dir.join("copilot-config.json")).unwrap_or_default();
        let default = &contract().presets[0];
        let load = |field: &str, fallback: &str| {
            raw[field]
                .as_str()
                .filter(|value| !value.is_empty())
                .unwrap_or(fallback)
                .trim()
                .to_owned()
        };
        Config {
            provider_id: load("provider_id", &default.id),
            base_url: load("base_url", &default.default_base_url),
            model: load("model", &default.default_model),
            temperature: raw["temperature"]
                .as_f64()
                .or_else(|| raw["temperature"].as_str()?.trim().parse::<f64>().ok())
                .filter(|value| value.is_finite())
                .unwrap_or(0.2)
                .clamp(0.0, 1.5),
        }
    }

    fn write_json(&self, file: &str, value: &impl Serialize) -> io::Result<()> {
        fs::create_dir_all(&self.dir)?;
        // NamedTempFile is created with mode 0600 on Unix. Replace atomically
        // so readers in the standalone Python app only see complete JSON.
        let mut draft = tempfile::NamedTempFile::new_in(&self.dir)?;
        serde_json::to_writer_pretty(&mut draft, value)?;
        draft.write_all(b"\n")?;
        draft.as_file().sync_all()?;
        draft.persist(self.dir.join(file))?;
        Ok(())
    }

    pub(super) fn save_config(&self, config: &Config) -> io::Result<()> {
        self.write_json("copilot-config.json", config)
    }

    pub(super) fn secrets(&self) -> Map<String, Value> {
        match read_json(&self.dir.join("copilot-secrets.json")) {
            Some(Value::Object(entries)) => entries,
            _ => Map::new(),
        }
    }

    pub(super) fn api_key(entries: &Map<String, Value>, provider: &str) -> Option<String> {
        #[cfg(target_os = "macos")]
        if let Some(key) = keychain(&["find-generic-password", "-s", SERVICE, "-a", provider, "-w"])
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .map(|key| key.trim().to_owned())
            .filter(|key| !key.is_empty())
        {
            return Some(key);
        }
        let entry = entries.get(provider)?;
        let bytes = STANDARD.decode(entry["ciphertext"].as_str()?).ok()?;
        let bytes = match entry["scheme"].as_str()? {
            PRIVATE_FILE => bytes,
            #[cfg(windows)]
            DPAPI => dpapi(bytes, false).ok()?,
            _ => return None,
        };
        String::from_utf8(bytes).ok().filter(|key| !key.is_empty())
    }

    pub(super) fn save_key(&self, provider: &str, key: Option<&str>) -> io::Result<()> {
        #[cfg(target_os = "macos")]
        match key {
            Some(key)
                if keychain(&[
                    "add-generic-password",
                    "-U",
                    "-s",
                    SERVICE,
                    "-a",
                    provider,
                    "-w",
                    key,
                ])
                .is_some() =>
            {
                return Ok(());
            }
            None => {
                keychain(&["delete-generic-password", "-s", SERVICE, "-a", provider]);
            }
            _ => {}
        }
        let mut entries = self.secrets();
        if let Some(key) = key {
            #[cfg(windows)]
            let (scheme, bytes) = (DPAPI, dpapi(key.as_bytes().to_vec(), true)?);
            #[cfg(not(windows))]
            let (scheme, bytes) = (PRIVATE_FILE, key.as_bytes());
            entries.insert(
                provider.into(),
                json!({"scheme": scheme, "ciphertext": STANDARD.encode(bytes)}),
            );
        } else if entries.remove(provider).is_none() {
            return Ok(());
        }
        self.write_json("copilot-secrets.json", &entries)
    }
}

pub(super) fn backend_label() -> &'static str {
    if cfg!(windows) {
        "Windows DPAPI (OS User Key)"
    } else if cfg!(target_os = "macos") {
        "macOS Keychain"
    } else {
        "Local Private File (0600)"
    }
}

#[cfg(target_os = "macos")]
const SERVICE: &str = "lo2cin4bt.copilot";

#[cfg(all(target_os = "macos", not(test)))]
fn keychain(args: &[&str]) -> Option<Vec<u8>> {
    let output = std::process::Command::new("/usr/bin/security")
        .args(args)
        .output()
        .ok()?;
    output.status.success().then_some(output.stdout)
}

// Unit tests exercise the private-file fallback without opening the user's Keychain.
#[cfg(all(target_os = "macos", test))]
fn keychain(_args: &[&str]) -> Option<Vec<u8>> {
    None
}

#[cfg(windows)]
fn dpapi(mut bytes: Vec<u8>, protect: bool) -> io::Result<Vec<u8>> {
    use std::ptr::{null, null_mut};
    use windows_sys::Win32::Foundation::LocalFree;
    use windows_sys::Win32::Security::Cryptography::{
        CryptProtectData, CryptUnprotectData, CRYPTPROTECT_UI_FORBIDDEN, CRYPT_INTEGER_BLOB,
    };

    let input = CRYPT_INTEGER_BLOB {
        cbData: u32::try_from(bytes.len()).map_err(io::Error::other)?,
        pbData: bytes.as_mut_ptr(),
    };
    let mut output = CRYPT_INTEGER_BLOB {
        cbData: 0,
        pbData: null_mut(),
    };
    let description: Vec<u16> = "lo2cin4bt-copilot-key\0".encode_utf16().collect();
    // Both blobs stay live for the call. DPAPI allocates the output via LocalAlloc.
    let ok = unsafe {
        if protect {
            CryptProtectData(
                &input,
                description.as_ptr(),
                null(),
                null(),
                null(),
                CRYPTPROTECT_UI_FORBIDDEN,
                &mut output,
            )
        } else {
            CryptUnprotectData(
                &input,
                null_mut(),
                null(),
                null(),
                null(),
                CRYPTPROTECT_UI_FORBIDDEN,
                &mut output,
            )
        }
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    if output.pbData.is_null() {
        return Ok(Vec::new());
    }
    // The returned allocation is valid for cbData bytes until LocalFree.
    Ok(unsafe {
        let result = std::slice::from_raw_parts(output.pbData, output.cbData as usize).to_vec();
        LocalFree(output.pbData.cast());
        result
    })
}
