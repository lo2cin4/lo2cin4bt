//! Freeze relative input paths without loading any strategy or executing its code.
//! Usage: freeze_inputs ROOT LIST OUT.json. Each line is a relative file/directory.
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};

fn collect(root: &Path, path: &Path, files: &mut BTreeMap<String, Value>) -> io::Result<()> {
    if path
        .components()
        .any(|c| !matches!(c, Component::Normal(_)))
        || path.as_os_str().is_empty()
    {
        return Err(io::Error::other("input must be a relative path"));
    }
    let source = root.join(path);
    let key = path.to_string_lossy().replace('\\', "/");
    if files.contains_key(&key) {
        return Ok(());
    }
    if !source.try_exists()? {
        files.insert(key, json!({"missing":true}));
        return Ok(());
    }
    if source.symlink_metadata()?.is_symlink() || !source.canonicalize()?.starts_with(root) {
        return Err(io::Error::other(format!("external path {key}")));
    }
    if source.is_dir() {
        let mut count = 0;
        for item in fs::read_dir(&source)? {
            collect(root, &path.join(item?.file_name()), files)?;
            count += 1;
        }
        if count == 0 {
            files.insert(key, json!({"empty":true}));
        }
    } else {
        let mut file = File::open(source)?;
        let before = file.metadata()?;
        let mut digest = Sha256::new();
        let bytes = io::copy(&mut file, &mut digest)?;
        if before.len() != bytes || before.modified()? != file.metadata()?.modified()? {
            return Err(io::Error::other(format!("changed during read {key}")));
        }
        files.insert(
            key,
            json!({"bytes":bytes,"sha256":format!("{:x}",digest.finalize())}),
        );
    }
    Ok(())
}

fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).map(PathBuf::from).collect();
    let [base, list, out] = args.as_slice() else {
        return Err(io::Error::other("ROOT LIST OUT.json"));
    };
    let root = base.canonicalize()?;
    let inputs = fs::read_to_string(list)?;
    let mut files = BTreeMap::new();
    for line in inputs.lines().map(str::trim).filter(|s| !s.is_empty()) {
        collect(&root, Path::new(line), &mut files)?;
    }
    let missing: Vec<_> = files
        .iter()
        .filter(|(_, v)| !v["sha256"].is_string())
        .map(|(k, _)| k)
        .collect();
    let encoded = serde_json::to_vec_pretty(
        &json!({"schema":"input-freeze.v1","files":files,"unresolved":missing}),
    )?;
    File::create_new(out)?.write_all(&encoded)?;
    println!(
        "files={} unresolved={} sha256={:x}",
        files.len(),
        missing.len(),
        Sha256::digest(&encoded)
    );
    if !missing.is_empty() {
        return Err(io::Error::other(format!("{missing:?}")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fail_closed() {
        let mut map = BTreeMap::new();
        let root = Path::new(".").canonicalize().unwrap();
        assert!(collect(&root, Path::new("../outside"), &mut map).is_err());
        collect(&root, Path::new("missing-input-for-freeze-test"), &mut map).unwrap();
        assert_eq!(map.values().next().unwrap()["missing"], true);
    }
}
