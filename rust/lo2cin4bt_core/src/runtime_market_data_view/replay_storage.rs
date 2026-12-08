//! Immutable uncompressed IPC spill blocks for validated source batches.
//! Readers retain disk-backed Arrow buffers; no rechunk/deep-read fallback is
//! requested. The runtime bundle owns the scratch lease after preparation.
use super::*;
use arrow_buffer::Buffer;
use arrow_ipc::{
    convert::fb_to_schema,
    reader::{read_footer_length, FileDecoder},
    root_as_footer,
    writer::FileWriter,
};
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::ptr::NonNull;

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

    pub(super) fn write(&self, sequence: usize, frame: &ArrowTable) -> Result<PathBuf, String> {
        if sequence >= 4096 {
            return Err("runtime_source_resource_error: IPC block metadata budget exceeded".into());
        }
        let path = self.directory.path().join(format!("{sequence:016}.ipc"));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|error| format!("runtime source spill open failed: {error}"))?;
        {
            let mut writer = FileWriter::try_new(&mut file, frame.schema())
                .map_err(|error| format!("runtime source spill write failed: {error}"))?;
            for batch in frame.batches() {
                writer
                    .write(&batch?)
                    .map_err(|error| format!("runtime source spill write failed: {error}"))?;
            }
            writer
                .finish()
                .map_err(|error| format!("runtime source spill write failed: {error}"))?;
        }
        file.sync_all()
            .map_err(|error| format!("runtime source spill sync failed: {error}"))?;
        Ok(path)
    }

    pub(super) fn write_next(&self, frame: &ArrowTable) -> Result<PathBuf, String> {
        let sequence = self
            .next_sequence
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.write(sequence, frame)
    }
}

pub(super) struct PreparedFrameSink<'a> {
    storage: Option<&'a ReplaySpillStorage>,
    frames: Vec<ArrowTable>,
}
impl<'a> PreparedFrameSink<'a> {
    pub(super) fn new(storage: Option<&'a ReplaySpillStorage>) -> Self {
        Self {
            storage,
            frames: Vec::new(),
        }
    }
    pub(super) fn push(&mut self, mut frame: ArrowTable) -> Result<(), String> {
        if self.frames.len() >= 4096 || frame.width() > 256 {
            return Err(
                "runtime_source_resource_error: prepared frame metadata budget exceeded".into(),
            );
        }
        if let Some(storage) = self.storage {
            let path = storage.write_next(&frame)?;
            drop(frame);
            frame = read_mapped_source_block(&path)?;
        }
        self.frames.push(frame);
        Ok(())
    }
    pub(super) fn finish(self) -> Result<ArrowTable, String> {
        ArrowTable::stack(self.frames)
    }
}

pub(super) fn read_mapped_source_block(path: &Path) -> Result<ArrowTable, String> {
    let file =
        File::open(path).map_err(|error| format!("runtime source spill read failed: {error}"))?;
    // The private spill file is written once and remains immutable while mapped.
    let mapping =
        Arc::new(unsafe { memmap2::Mmap::map(&file) }.map_err(|error| error.to_string())?);
    let address = NonNull::new(mapping.as_ptr().cast_mut()).ok_or("empty spill mapping")?;
    // The Arrow buffers keep the mapping alive independently of the file handle.
    let buffer = unsafe { Buffer::from_custom_allocation(address, mapping.len(), mapping) };
    let trailer = buffer.len().checked_sub(10).ok_or("missing IPC footer")?;
    let footer_len = read_footer_length(buffer[trailer..].try_into().unwrap())
        .map_err(|error| error.to_string())?;
    let start = trailer
        .checked_sub(footer_len)
        .ok_or("invalid IPC footer size")?;
    let footer = root_as_footer(&buffer[start..trailer]).map_err(|error| error.to_string())?;
    let schema = Arc::new(fb_to_schema(footer.schema().ok_or("missing IPC schema")?));
    let mut decoder = FileDecoder::new(schema.clone(), footer.version());
    let block_buffer = |block: arrow_ipc::Block| -> Result<Buffer, String> {
        let offset = usize::try_from(block.offset()).map_err(|error| error.to_string())?;
        let metadata =
            usize::try_from(block.metaDataLength()).map_err(|error| error.to_string())?;
        let body = usize::try_from(block.bodyLength()).map_err(|error| error.to_string())?;
        let length = metadata.checked_add(body).ok_or("invalid IPC block size")?;
        if offset.checked_add(length).is_none_or(|end| end > start) {
            return Err("invalid IPC block range".into());
        }
        Ok(buffer.slice_with_length(offset, length))
    };
    for block in footer.dictionaries().iter().flatten() {
        decoder
            .read_dictionary(block, &block_buffer(*block)?)
            .map_err(|error| error.to_string())?;
    }
    let mut batches = Vec::new();
    for block in footer.recordBatches().iter().flatten() {
        if let Some(batch) = decoder
            .read_record_batch(block, &block_buffer(*block)?)
            .map_err(|error| error.to_string())?
        {
            batches.push(batch);
        }
    }
    ArrowTable::from_batches(schema, batches)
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
            ArrowTable::new(
                3,
                vec![
                    ArrowColumn::from_values(
                        "value",
                        [Some(-0.0), Some(f64::from_bits(bits)), None],
                    ),
                    ArrowColumn::from_values("clock", [-1_i64, 1, i64::MAX]),
                    ArrowColumn::from_values("id", [Some("來源"), None, Some("z")]),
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
            .write(4096, &output)
            .unwrap_err()
            .contains("resource_error"));
        drop(output);
        drop(storage);
        assert!(!directory.exists());
    }
}
