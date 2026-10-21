//! Immutable uncompressed IPC spill blocks for validated source batches.
//! Readers retain disk-backed Arrow buffers; no rechunk/deep-read fallback is
//! requested. The runtime bundle owns the scratch lease after preparation.
use super::*;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};

pub(super) const RETAINED_SOURCE_BYTE_BUDGET: usize = 64 * 1024 * 1024;

pub(super) struct ReplaySpillStorage {
    directory: tempfile::TempDir,
    next_sequence: std::sync::atomic::AtomicUsize,
}

impl ReplaySpillStorage {
    #[cfg(test)]
    pub(super) fn directory_path(&self) -> std::path::PathBuf {
        self.directory.path().to_path_buf()
    }
    pub(super) fn new() -> Result<Self, String> {
        // OS-owned temporary storage, outside the sealed bundle/product repo.
        // The directory lease remains alive with all candidate bundle clones.
        let directory = tempfile::Builder::new()
            .prefix("lo2cin4bt-source-spill-")
            .tempdir()
            .map_err(|error| format!("runtime source spill creation failed: {error}"))?;
        Ok(Self {
            directory,
            next_sequence: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    pub(super) fn write(&self, sequence: usize, frame: &mut DataFrame) -> Result<PathBuf, String> {
        if sequence >= 4096 {
            return Err("runtime_source_resource_error: IPC block metadata budget exceeded".into());
        }
        let path = self.directory.path().join(format!("{sequence:016}.ipc"));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|error| format!("runtime source spill open failed: {error}"))?;
        IpcWriter::new(&mut file)
            .with_compression(None)
            .with_parallel(false)
            .finish(frame)
            .map_err(|error| format!("runtime source spill write failed: {error}"))?;
        file.sync_all()
            .map_err(|error| format!("runtime source spill sync failed: {error}"))?;
        Ok(path)
    }

    pub(super) fn write_next(&self, frame: &mut DataFrame) -> Result<PathBuf, String> {
        let sequence = self
            .next_sequence
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.write(sequence, frame)
    }
}

pub(super) struct PreparedFrameSink<'a> {
    storage: Option<&'a ReplaySpillStorage>,
    result: Option<DataFrame>,
    blocks: usize,
}
impl<'a> PreparedFrameSink<'a> {
    pub(super) fn new(storage: Option<&'a ReplaySpillStorage>) -> Self {
        Self {
            storage,
            result: None,
            blocks: 0,
        }
    }
    pub(super) fn push(&mut self, mut frame: DataFrame) -> Result<(), String> {
        if self.blocks >= 4096 || frame.width() > 256 {
            return Err(
                "runtime_source_resource_error: prepared frame metadata budget exceeded".into(),
            );
        }
        self.blocks += 1;
        if let Some(storage) = self.storage {
            let path = storage.write_next(&mut frame)?;
            drop(frame);
            frame = read_mapped_source_block(&path)?;
        }
        if let Some(result) = &mut self.result {
            result
                .vstack_mut_owned(frame)
                .map_err(|error| error.to_string())?;
        } else {
            self.result = Some(frame);
        }
        Ok(())
    }
    pub(super) fn finish(self) -> Result<DataFrame, String> {
        self.result
            .ok_or_else(|| "runtime_source_resource_error: empty prepared frame".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn prepared_spill_preserves_nan_null_and_clock_bits_and_cleans_up() {
        let storage = Arc::new(ReplaySpillStorage::new().unwrap());
        let directory = storage.directory.path().to_path_buf();
        let mut sink = PreparedFrameSink::new(Some(&storage));
        let bits = 0x7ff8_0000_0000_0017;
        sink.push(
            DataFrame::new(
                3,
                vec![
                    Series::new(
                        "value".into(),
                        [Some(-0.0), Some(f64::from_bits(bits)), None],
                    )
                    .into(),
                    Series::new("clock".into(), [-1_i64, 1, i64::MAX]).into(),
                    Series::new("id".into(), [Some("來源"), None, Some("z")]).into(),
                ],
            )
            .unwrap(),
        )
        .unwrap();
        let output = sink.finish().unwrap();
        let values = output.column("value").unwrap().f64().unwrap();
        assert_eq!(values.get(0).unwrap().to_bits(), (-0.0f64).to_bits());
        assert_eq!(values.get(1).unwrap().to_bits(), bits);
        assert_eq!(values.get(2), None);
        assert_eq!(
            output.column("clock").unwrap().i64().unwrap().get(2),
            Some(i64::MAX)
        );
        assert_eq!(
            output.column("id").unwrap().str().unwrap().get(0),
            Some("來源")
        );
        assert!(storage
            .write(4096, &mut output.clone())
            .unwrap_err()
            .contains("resource_error"));
        drop(output);
        drop(storage);
        assert!(!directory.exists());
    }
}

pub(super) fn read_mapped_source_block(path: &Path) -> Result<DataFrame, String> {
    let file =
        File::open(path).map_err(|error| format!("runtime source spill read failed: {error}"))?;
    IpcReader::new(file)
        .memory_mapped(Some(path.to_path_buf()))
        .set_rechunk(false)
        .finish()
        .map_err(|error| format!("runtime source mapped read failed: {error}"))
}

// Only library tests can force tiny budgets to exercise spill on faithful
// fixtures. This is not a public CONFIG/environment capability.
pub(super) fn retained_source_byte_budget() -> usize {
    #[cfg(test)]
    if let Ok(value) = std::env::var("LO2CIN4BT_TEST_REPLAY_SOURCE_BYTES") {
        return value.parse().expect("test source budget must be a usize");
    }
    RETAINED_SOURCE_BYTE_BUDGET
}
