//! Stage only byte-identical source files beside a relocated, sealed market bundle.
//! The destination must be new. No path from the manifest is opened.
#[path = "../../saved_result_path.rs"]
mod saved_result_path;
#[path = "../src/market_data_kernel/stock_receipts.rs"]
mod stock_receipts;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    io::{self, Write},
    path::PathBuf,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).map(PathBuf::from).collect();
    let [manifest, source, root] = args.as_slice() else {
        return Err("MANIFEST.json INPUT_FOLDER NEW_RECEIPT_PARENT".into());
    };
    let data: Value = serde_json::from_slice(&fs::read(manifest)?)?;
    let policy = &data["tables"]["stock_basis_action_evidence"]["stock_price_basis_policy"];
    let rows = stock_receipts::receipts(policy)?;
    let mut wanted = BTreeMap::new();
    for row in rows {
        let digest = row["sha256"].as_str().unwrap();
        let relative = stock_receipts::location(row, root)?;
        if relative != PathBuf::from("source-receipts").join(format!("{digest}.parquet")) {
            return Err("expected relocated stock binding".into());
        }
        wanted.insert(digest, None);
    }
    for item in fs::read_dir(source)? {
        let item = item?;
        if !item.file_type()?.is_file() {
            continue;
        }
        let mut sha = Sha256::new();
        io::copy(&mut fs::File::open(item.path())?, &mut sha)?;
        if let Some(slot) = wanted.get_mut(format!("{:x}", sha.finalize()).as_str()) {
            *slot = Some(item.path());
        }
    }
    for (key, path) in &wanted {
        if path.is_none() {
            return Err(format!("Missing stock source {key}").into());
        }
    }
    let out = root.join("source-receipts");
    fs::create_dir(&out)?;
    for (key, path) in &wanted {
        let bytes = fs::read(path.as_ref().unwrap())?;
        if format!("{:x}", Sha256::digest(&bytes)) != *key {
            return Err("source changed during migration".into());
        }
        fs::File::create_new(out.join(format!("{key}.parquet")))?.write_all(&bytes)?;
    }
    println!("verified and staged {} distinct receipts", wanted.len());
    Ok(())
}
