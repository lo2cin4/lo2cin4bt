//! Shared immutable buffers with logarithmic access across replay chunks.
use super::*;

pub(super) struct NumericChunks<'a, T> {
    chunks: Vec<&'a [T]>,
    starts: Vec<usize>,
}

impl<'a, T: Copy> NumericChunks<'a, T> {
    pub fn new(chunks: impl Iterator<Item = &'a [T]>) -> Self {
        let mut result = Self { chunks: Vec::new(), starts: Vec::new() };
        let mut offset = 0;
        for chunk in chunks {
            if !chunk.is_empty() {
                result.starts.push(offset);
                result.chunks.push(chunk);
            }
            offset += chunk.len();
        }
        result
    }

    pub fn at(&self, index: usize) -> T {
        // Callers have checked lengths/nulls and use validated source indices.
        let chunk = self.starts.partition_point(|start| *start <= index) - 1;
        self.chunks[chunk][index - self.starts[chunk]]
    }
}

pub(super) struct StringChunks {
    chunks: Vec<StringChunked>,
    starts: Vec<usize>,
}

impl StringChunks {
    pub fn new(values: &StringChunked) -> Self {
        let mut result = Self { chunks: Vec::new(), starts: Vec::new() };
        let mut offset = 0;
        for chunk in values.chunks() {
            if !chunk.is_empty() {
                result.starts.push(offset);
                // Slice shares the original immutable Arrow buffer.
                result.chunks.push(values.slice(offset as i64, chunk.len()));
            }
            offset += chunk.len();
        }
        result
    }

    pub fn at(&self, index: usize) -> &str {
        let chunk = self.starts.partition_point(|start| *start <= index) - 1;
        self.chunks[chunk].get(index - self.starts[chunk]).expect("validated nonnull source")
    }
}

#[derive(Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum ExecutionRowKey<'a> {
    Session(&'a str),
    Timestamp(i64),
}

impl<'a> ExecutionRowKey<'a> {
    pub fn text(self) -> Result<Cow<'a, str>, String> {
        match self {
            Self::Session(value) => Ok(Cow::Borrowed(value)),
            Self::Timestamp(value) => format_timestamp(value).map(Cow::Owned),
        }
    }
}

pub(super) fn execution_float_column(source: &DataFrame, name: &str) -> Result<Column, String> {
    let column = source.column(name).map_err(|error| error.to_string())?
        .cast(&DataType::Float64).map_err(|error| error.to_string())?;
    if column.f64().map_err(|error| error.to_string())?.iter()
        .any(|value| !value.is_some_and(f64::is_finite)) {
        return Err(format!("{name} contains invalid value"));
    }
    Ok(column)
}
