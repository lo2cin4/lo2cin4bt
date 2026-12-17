//! Local, deterministic ML research. Symmetric CV is diagnostic only.
//! Executable alpha is fitted forward on fully resolved training labels.
mod cv;
mod demo;
mod discovery;
mod execution;
mod importance;
mod labels;
mod meta;
mod models;
mod report;
mod selection;
mod storage;
mod vault;

pub use cv::*;
pub use demo::*;
pub use discovery::*;
pub use execution::*;
pub use importance::*;
pub use labels::*;
pub use meta::*;
pub use models::*;
pub use report::*;
pub use selection::*;
pub use storage::*;
pub use vault::*;

use sha2::{Digest, Sha256};

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn hash_json(value: &impl serde::Serialize) -> Result<String, String> {
    let mut h = Sha256::new();
    serde_json::to_writer(&mut h, value).map_err(|e| e.to_string())?;
    Ok(format!("{:x}", h.finalize()))
}

// SplitMix64. Local state, independent of thread scheduling and host RNG.
struct Random(u64);
impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

pub(crate) fn shuffle<T>(items: &mut [T], seed: u64) {
    let mut rng = Random(seed);
    for i in (1..items.len()).rev() {
        let j = ((rng.next() as u128 * (i + 1) as u128) >> 64) as usize;
        items.swap(i, j);
    }
}
