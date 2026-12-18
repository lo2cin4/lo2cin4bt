use super::*;
use bytes::Bytes;
use flate2::{write::DeflateEncoder, Compression};
use http_body_util::Full;
use hyper::{Method, Request};
use serde_json::Value;
use std::io::Write;
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

const USER: &[&str] = &[
    "workspace/indicators/custom/dual_threshold.json",
    "outputs/app/result.bin",
    "copilot/settings.json",
    "other/user.txt",
];
const BEFORE: &[u8] = b"\0original\xff\r\n";
const AFTER: &[u8] = b"new version";

fn put32(target: &mut Vec<u8>, n: usize) {
    target.extend((n as u32).to_le_bytes());
}
fn put16(target: &mut Vec<u8>, n: usize) {
    target.extend((n as u16).to_le_bytes());
}

// Build real ZIP records, including Windows-style separators and Unix attributes.
fn zip(entries: &[(&str, usize)]) -> Vec<u8> {
    let mut bytes = vec![];
    let mut central = vec![];
    for &(name, attrs) in entries {
        let offset = bytes.len();
        let mut deflate = DeflateEncoder::new(vec![], Compression::fast());
        deflate.write_all(AFTER).unwrap();
        let compressed = deflate.finish().unwrap();
        let mut header = vec![20, 0, 0, 0, 8, 0, 0, 0, 0, 0];
        put32(&mut header, crc32fast::hash(AFTER) as usize);
        put32(&mut header, compressed.len());
        put32(&mut header, AFTER.len());
        put16(&mut header, name.len());
        put16(&mut header, 0);
        bytes.extend(b"PK\x03\x04");
        bytes.extend(&header);
        bytes.extend(name.as_bytes());
        bytes.extend(compressed);
        central.extend(b"PK\x01\x02\x14\x03");
        central.extend(header);
        central.extend([0; 6]);
        put32(&mut central, attrs);
        put32(&mut central, offset);
        central.extend(name.as_bytes());
    }
    let offset = bytes.len();
    bytes.extend(&central);
    bytes.extend(b"PK\x05\x06\0\0\0\0");
    put16(&mut bytes, entries.len());
    put16(&mut bytes, entries.len());
    put32(&mut bytes, central.len());
    put32(&mut bytes, offset);
    put16(&mut bytes, 0);
    bytes
}

fn files() -> Vec<(&'static str, usize)> {
    FILES
        .iter()
        .chain(USER)
        .copied()
        .chain([
            "plotter\\web\\dist\\index.html",
            "plotter/web/dist/new.js",
            "app/contracts/file",
            "backtester/contracts/file",
            "runtime_contracts/file",
            "docs/file",
            "skills/file",
            "agents/file",
        ])
        .map(|name| (name, 0))
        .collect()
}

fn fixture() -> TempDir {
    let root = tempfile::tempdir().unwrap();
    for &name in REQUIRED
        .iter()
        .chain(USER)
        .chain(["plotter/web/dist/old.js"].iter())
    {
        let path = root.path().join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, BEFORE).unwrap();
    }
    root
}

fn unchanged(root: &Path, names: &[&str]) {
    for name in names {
        assert_eq!(fs::read(root.join(name)).unwrap(), BEFORE, "{name}");
    }
}

async fn mock(zip: Vec<u8>, tamper: bool) -> String {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", server.local_addr().unwrap());
    let name = release::archive_name("3.1.0", env::consts::OS, env::consts::ARCH).unwrap();
    let metadata = json!({"tag_name":"v3.1.0", "html_url":format!("{url}/release"),"body":"Notes",
        "assets":[{"name":name, "browser_download_url":format!("{url}/zip")},
                  {"name":format!("{name}.sha256"),"browser_download_url":format!("{url}/checksum")}]
    }).to_string();
    let digest = Sha256::digest(if tamper { &[][..] } else { &zip });
    let checksum = format!("{digest:x}  {name}\r\n");
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = server.accept().await {
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            let bytes = match request.split(|b| *b == b' ').nth(1).unwrap() {
                b"/latest" => metadata.as_bytes(),
                b"/zip" => &zip,
                b"/checksum" => checksum.as_bytes(),
                _ => panic!("unexpected asset"),
            };
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
                        bytes.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            socket.write_all(bytes).await.unwrap();
        }
    });
    format!("{url}/latest")
}

async fn call(app: &Gateway, action: &str, body: &'static str, expected: StatusCode) -> Value {
    let request = Request::builder()
        .method(if action == "check" {
            Method::GET
        } else {
            Method::POST
        })
        .uri(format!("/api/app/update-{action}"))
        .header("Host", "127.0.0.1:2424")
        .header("Origin", "http://127.0.0.1:2424")
        .header("Content-Type", "application/json")
        .body(
            Full::new(Bytes::from_static(body.as_bytes()))
                .map_err(|never| match never {})
                .boxed_unsync(),
        )
        .unwrap();
    let reply = app.handle(request).await;
    let status = reply.status();
    let value =
        serde_json::from_slice(&reply.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(status, expected, "{value}");
    value
}

#[tokio::test]
async fn loopback_check_and_in_place_update_preserve_user_bytes() {
    let root = fixture();
    let path = root.path();
    let mut app = Gateway::new(path.join("alternate"), path.to_owned());
    app.updater.endpoint = Some(mock(zip(&files()), false).await);
    let check = call(&app, "check", "", StatusCode::OK).await;
    assert_eq!(check["update_available"], true);
    assert_eq!(check["latest_version"], "3.1.0");
    assert_eq!(check["release_notes"], "Notes");
    let changed = call(
        &app,
        "apply",
        r#"{"expected_version":"3.0.1"}"#,
        StatusCode::BAD_GATEWAY,
    )
    .await;
    assert!(changed["detail"]
        .as_str()
        .unwrap()
        .contains("Release changed"));
    unchanged(path, &REQUIRED);
    let result = call(
        &app,
        "apply",
        r#"{"no_restart":true,"expected_version":"3.1.0"}"#,
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        result,
        json!({"status":"updated","new_version":"3.1.0","previous_version":VERSION,"restart_supported":false})
    );
    for (name, _) in files() {
        if !USER.contains(&name) {
            assert_eq!(fs::read(path.join(name.replace('\\', "/"))).unwrap(), AFTER);
        }
    }
    assert!(!path.join("plotter/web/dist/old.js").exists());
    unchanged(path, USER);
    #[cfg(unix)]
    for name in EXECUTABLES.iter() {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(path.join(name)).unwrap().permissions().mode() & 0o777,
            0o755
        );
    }
    unchanged(path, &[OLD.as_str()]);
    install::cleanup(path).unwrap();
    assert!(!path.join(OLD.as_str()).exists());
    assert!(!path.join("_update_staging").exists());
    unchanged(path, USER);
}

#[tokio::test]
async fn checksum_failure_removes_stage_before_swap() {
    let root = fixture();
    let mut app = Gateway::new(root.path().into(), root.path().into());
    app.updater.endpoint = Some(mock(zip(&files()), true).await);
    let result = call(
        &app,
        "apply",
        r#"{"no_restart":true}"#,
        StatusCode::BAD_GATEWAY,
    )
    .await;
    assert!(result["detail"].as_str().unwrap().contains("SHA-256"));
    assert!(!root.path().join("_update_staging").exists());
    assert!(!root.path().join(OLD.as_str()).exists());
    unchanged(root.path(), &REQUIRED);
    unchanged(root.path(), USER);
}

#[tokio::test]
async fn offline_and_untrusted_input_are_non_mutating() {
    let root = fixture();
    let mut app = Gateway::new(root.path().into(), root.path().into());
    app.updater.endpoint = Some("http://127.0.0.1:0/latest".into());
    let result = call(&app, "check", "", StatusCode::OK).await;
    assert_eq!(result["status"], "offline");
    assert_eq!(result["update_available"], false);
    call(
        &app,
        "apply",
        r#"{"zip_asset_url":"https://github.com/other"}"#,
        StatusCode::BAD_REQUEST,
    )
    .await;
    unchanged(root.path(), &REQUIRED);
}

#[test]
fn rollback_restores_all_replacements_on_launch_failure() {
    let root = fixture();
    let stage = install::Stage::create(root.path()).unwrap();
    let error = stage
        .install(&zip(&files()), || Err(io::Error::other("launch failed")))
        .unwrap_err();
    assert_eq!(error.to_string(), "launch failed");
    unchanged(root.path(), &REQUIRED);
    unchanged(root.path(), USER);
    unchanged(root.path(), &["plotter/web/dist/old.js"]);
    for name in [
        OLD.as_str(),
        "_update_staging",
        "docs",
        "plotter/web/dist/new.js",
    ] {
        assert!(!root.path().join(name).exists());
    }
}

#[cfg(windows)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn running_portable_image_can_be_renamed_and_replaced() {
    // Exercise the Windows image lock with a copy of this exact test binary.
    // The child uses the real environment override and only its temporary tree.
    let exe = env::current_exe().unwrap();
    if let Some(sandbox) = env::var_os("UPDATE_TEST_SANDBOX") {
        let path = Path::new(&sandbox);
        assert!(portable(path));
        assert!(path.starts_with(env::temp_dir()));
        let app = Gateway::new(path.into(), path.into());
        call(&app, "apply", r#"{"no_restart":true}"#, StatusCode::OK).await;
        assert!(path.join(OLD.as_str()).is_file());
        return;
    }
    let root = fixture();
    let path = root.path();
    let copy = path.join(&*APP);
    fs::copy(&exe, &copy).unwrap();
    let status = std::process::Command::new(&copy)
        .args([
            "--exact",
            "updater::tests::running_portable_image_can_be_renamed_and_replaced",
        ])
        .current_dir(path)
        .env("UPDATE_TEST_SANDBOX", path)
        .env("LO2CIN4BT_UPDATE_API_URL", mock(zip(&files()), false).await)
        .status()
        .unwrap();
    assert!(status.success());
    assert_eq!(fs::read(copy).unwrap(), AFTER);
    assert_eq!(
        fs::metadata(path.join(OLD.as_str())).unwrap().len(),
        fs::metadata(exe).unwrap().len()
    );
    install::cleanup(path).unwrap();
    unchanged(path, USER);
}

#[cfg(windows)]
#[test]
fn locked_engine_rolls_back_the_executable_swap() {
    use std::os::windows::fs::OpenOptionsExt;
    let root = fixture();
    let path = root.path();
    let lock = fs::OpenOptions::new()
        .read(true)
        .share_mode(0)
        .open(path.join(&*ENGINE))
        .unwrap();
    let stage = install::Stage::create(path).unwrap();
    assert!(stage.install(&zip(&files()), || Ok(())).is_err());
    drop(lock);
    unchanged(path, &REQUIRED);
    unchanged(path, USER);
    assert!(!path.join(OLD.as_str()).exists());
    assert!(!path.join("_update_staging").exists());
}

#[test]
fn reject_unsafe_entries_and_incomplete_archives() {
    for bad in [
        ("../escape", 0),
        ("docs/../../outputs/data", 0),
        ("C:\\file", 0),
        ("/etc/file", 0),
        ("\\\\server\\file", 0),
        ("docs/NUL.txt", 0),
        ("docs/foo:bar", 0),
        ("docs/link", 0xa0000000),
        ("docs/junction", 0x400),
        ("DOCS/FILE", 0),
    ] {
        let mut entries = files();
        entries.push(bad);
        let root = fixture();
        let stage = install::Stage::create(root.path()).unwrap();
        assert!(stage.install(&zip(&entries), || Ok(())).is_err(), "{bad:?}");
        unchanged(root.path(), &REQUIRED);
        unchanged(root.path(), USER);
    }
    for bytes in [zip(&[(APP.as_str(), 0)]), vec![], vec![0xff; 128]] {
        let root = fixture();
        assert!(archive::extract(&bytes, &root.path().join("test")).is_err());
    }
}
