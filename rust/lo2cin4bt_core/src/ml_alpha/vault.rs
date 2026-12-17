use super::{
    storage::{is_digest, publish_json, regular_file},
    AlphaResult,
};
use serde::{Deserialize, Serialize};
use std::{
    fs, io,
    path::{Path, PathBuf},
};

const SEAL: &str = "holdout_seal.json";
const RECEIPT: &str = "holdout_receipt.json";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct HoldoutSeal {
    pub dataset_sha256: String,
    /// First decision reserved for the final frozen model.
    pub holdout_start_ts: i64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HoldoutReceipt {
    pub seal: HoldoutSeal,
    pub model_hash: String,
    pub trial_count: usize,
}

/// Keep one persistent vault directory per study across process restarts,
/// signal IDs, hyperparameter choices and output locations.
pub struct HoldoutVault {
    root: PathBuf,
    seal: HoldoutSeal,
}

impl HoldoutVault {
    pub fn seal(root: &Path, seal: HoldoutSeal) -> AlphaResult<Self> {
        if !is_digest(&seal.dataset_sha256) {
            return Err("invalid holdout dataset".into());
        }
        fs::create_dir_all(root)?;
        if !root.join(SEAL).try_exists()? {
            publish_json(root, SEAL, &seal)?;
        }
        let vault = Self {
            root: root.canonicalize()?,
            seal,
        };
        vault.check()?;
        Ok(vault)
    }

    fn check(&self) -> AlphaResult<()> {
        if self.root.join(RECEIPT).try_exists()? {
            return Err("holdout already consumed".into());
        }
        let actual = io::read_to_string(regular_file(&self.root, SEAL)?)?;
        if serde_json::to_string(&self.seal)? != actual {
            return Err("sealed holdout boundary or dataset changed".into());
        }
        Ok(())
    }

    /// Commit before releasing the first prediction. The atomic no-clobber
    /// receipt, not the preliminary check, arbitrates concurrent contenders.
    /// A later failure deliberately does not restore the right to peek.
    pub fn open_once(&self, model_hash: String, trial_count: usize) -> AlphaResult<HoldoutReceipt> {
        self.check()?;
        if !is_digest(&model_hash) || trial_count == 0 {
            return Err("invalid holdout trial identity".into());
        }
        let receipt = HoldoutReceipt {
            seal: self.seal.clone(),
            model_hash,
            trial_count,
        };
        publish_json(&self.root, RECEIPT, &receipt)?;
        Ok(receipt)
    }
}
