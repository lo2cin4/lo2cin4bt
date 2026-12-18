//! Research inputs for pit_data.v1. All event and decision clocks are UTC
//! nanoseconds. These features do not supply execution prices or order clocks.
//! Read a file or directory with [read_pit_parquet], then pin the fingerprint
//! and per-series policies in a [PitManifest] before [PitDataset::align].
mod alignment;
mod bars;
mod reader;
mod stationarity;
mod transforms;

pub use alignment::*;
pub use bars::*;
pub use reader::{read_pit, read_pit_parquet};
pub use stationarity::*;
pub use transforms::*;

#[derive(Debug, thiserror::Error)]
pub enum PitError {
    #[error("invalid PIT input: {0}")]
    Invalid(&'static str),
    #[error("{0}")]
    Data(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error(transparent)]
    Arrow(#[from] arrow_schema::ArrowError),
}
