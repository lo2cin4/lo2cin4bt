//! Shared heap budget for numeric history. Excess arrays are private, fixed-size
//! scratch mappings; read-only Arc clones retain the same storage lease.
use memmap2::{MmapMut, MmapOptions};
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

pub(super) struct HeapBudget {
    limit: usize,
    used: AtomicUsize,
}

impl HeapBudget {
    fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            used: AtomicUsize::new(0),
        })
    }
    fn reserve(self: &Arc<Self>, bytes: usize) -> Option<HeapLease> {
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes).filter(|total| *total <= self.limit)
            })
            .ok()?;
        Some(HeapLease {
            budget: self.clone(),
            bytes,
        })
    }
    #[cfg(test)]
    fn used_bytes(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }
}

struct HeapLease {
    budget: Arc<HeapBudget>,
    bytes: usize,
}
impl Drop for HeapLease {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

enum Storage<T: HistoryElement> {
    Heap {
        values: Vec<T>,
        _lease: HeapLease,
    },
    // Map must drop before the named file removes its Windows path.
    Disk {
        map: MmapMut,
        _file: tempfile::NamedTempFile,
    },
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for f64 {}
    impl Sealed for usize {}
}
// Both sealed types accept every bit pattern; no external implementations can
// invalidate the checked mapped-slice representation.
pub(crate) trait HistoryElement: sealed::Sealed + Copy {}
impl HistoryElement for f64 {}
impl HistoryElement for usize {}
pub(crate) struct BudgetedHistory<T: HistoryElement> {
    storage: Storage<T>,
    length: usize,
}
pub(crate) type NumericHistory = BudgetedHistory<f64>;
pub(crate) type RowHistory = BudgetedHistory<usize>;

fn shared_budget() -> Arc<HeapBudget> {
    static BUDGET: OnceLock<Arc<HeapBudget>> = OnceLock::new();
    BUDGET
        .get_or_init(|| {
            #[cfg(test)]
            if let Ok(value) = std::env::var("LO2CIN4BT_TEST_HISTORY_HEAP_BYTES") {
                return HeapBudget::new(
                    value.parse().expect("history test budget must be a usize"),
                );
            }
            HeapBudget::new(64 * 1024 * 1024)
        })
        .clone()
}

impl<T: HistoryElement> BudgetedHistory<T> {
    pub(crate) fn filled(length: usize, value: T) -> Result<Self, String> {
        Self::filled_with_budget(length, value, shared_budget())
    }

    fn filled_with_budget(
        length: usize,
        value: T,
        budget: Arc<HeapBudget>,
    ) -> Result<Self, String> {
        let bytes = length
            .checked_mul(std::mem::size_of::<T>())
            .filter(|bytes| *bytes <= isize::MAX as usize)
            .ok_or("computed_history_resource_error: numeric history length overflow")?;
        if let Some(lease) = budget.reserve(bytes) {
            let mut values = Vec::new();
            values
                .try_reserve_exact(length)
                .map_err(|error| format!("computed_history_resource_error: {error}"))?;
            values.resize(length, value);
            return Ok(Self {
                storage: Storage::Heap {
                    values,
                    _lease: lease,
                },
                length,
            });
        }
        let file = tempfile::Builder::new()
            .prefix("lo2cin4bt-numeric-history-")
            .tempfile()
            .map_err(|error| format!("computed_history_resource_error: {error}"))?;
        file.as_file()
            .set_len(
                u64::try_from(bytes)
                    .map_err(|error| format!("computed_history_resource_error: {error}"))?,
            )
            .map_err(|error| format!("computed_history_resource_error: {error}"))?;
        // SAFETY: this fixed-length file is owned exclusively by this object.
        // It is never resized or exposed to a product writer; the mapping and
        // file remain alive together, with the mapping dropped first.
        let map = unsafe { MmapOptions::new().len(bytes).map_mut(file.as_file()) }
            .map_err(|error| format!("computed_history_resource_error: {error}"))?;
        if map.as_ptr().align_offset(std::mem::align_of::<T>()) != 0 {
            return Err("computed_history_resource_error: unaligned numeric mapping".into());
        }
        let mut result = Self {
            storage: Storage::Disk { map, _file: file },
            length,
        };
        result.as_mut_slice().fill(value);
        Ok(result)
    }

    pub(crate) fn from_slice(values: &[T]) -> Result<Self, String> {
        let Some(&first) = values.first() else {
            let lease = shared_budget().reserve(0).expect("empty reservation");
            return Ok(Self {
                storage: Storage::Heap {
                    values: Vec::new(),
                    _lease: lease,
                },
                length: 0,
            });
        };
        let mut output = Self::filled(values.len(), first)?;
        output.as_mut_slice().copy_from_slice(values);
        Ok(output)
    }

    pub(crate) fn from_iter(
        values: impl IntoIterator<Item = T>,
        length: usize,
    ) -> Result<Self, String> {
        let mut values = values.into_iter();
        let Some(first) = values.next() else {
            if length == 0 {
                return Self::from_slice(&[]);
            }
            return Err(
                "computed_history_resource_error: iterator is shorter than declared length".into(),
            );
        };
        let mut output = Self::filled(length, first)?;
        let mut seen = 0usize;
        for value in std::iter::once(first).chain(values) {
            if seen >= length {
                return Err(
                    "computed_history_resource_error: iterator exceeds declared length".into(),
                );
            }
            output[seen] = value;
            seen += 1;
        }
        if seen != length {
            return Err(
                "computed_history_resource_error: iterator is shorter than declared length".into(),
            );
        }
        Ok(output)
    }

    pub(crate) fn as_slice(&self) -> &[T] {
        match &self.storage {
            Storage::Heap { values, .. } => values,
            Storage::Disk { map, .. } => {
                // SAFETY: length/byte count/alignment were checked at creation;
                // every sealed element bit pattern is valid and the mapping outlives this
                // borrow. Mutable access requires an exclusive object borrow.
                unsafe { std::slice::from_raw_parts(map.as_ptr().cast(), self.length) }
            }
        }
    }

    pub(super) fn as_mut_slice(&mut self) -> &mut [T] {
        match &mut self.storage {
            Storage::Heap { values, .. } => values,
            Storage::Disk { map, .. } => unsafe {
                // SAFETY: the same bounds/alignment proof as as_slice applies;
                // &mut self guarantees no overlapping Rust read/write borrow.
                std::slice::from_raw_parts_mut(map.as_mut_ptr().cast(), self.length)
            },
        }
    }

    #[cfg(test)]
    fn disk_path(&self) -> Option<&std::path::Path> {
        match &self.storage {
            Storage::Disk { _file, .. } => Some(_file.path()),
            _ => None,
        }
    }
}

#[derive(Clone)]
pub(crate) struct StoredField(pub(crate) Arc<NumericHistory>);
impl StoredField {
    pub(crate) fn new(values: NumericHistory) -> Self {
        Self(Arc::new(values))
    }
    pub(crate) fn as_slice(&self) -> &[f64] {
        self.0.as_slice()
    }
}
impl AsRef<[f64]> for StoredField {
    fn as_ref(&self) -> &[f64] {
        self.as_slice()
    }
}
impl Deref for StoredField {
    type Target = [f64];
    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}
impl std::fmt::Debug for StoredField {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.as_slice().fmt(f)
    }
}
impl PartialEq for StoredField {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}
impl PartialEq<Vec<f64>> for StoredField {
    fn eq(&self, other: &Vec<f64>) -> bool {
        self.as_slice() == other.as_slice()
    }
}
impl<const N: usize> PartialEq<[f64; N]> for StoredField {
    fn eq(&self, other: &[f64; N]) -> bool {
        self.as_slice() == other
    }
}
impl<'a> IntoIterator for &'a StoredField {
    type Item = &'a f64;
    type IntoIter = std::slice::Iter<'a, f64>;
    fn into_iter(self) -> Self::IntoIter {
        self.as_slice().iter()
    }
}

impl<T: HistoryElement> Deref for BudgetedHistory<T> {
    type Target = [T];
    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}
impl<T: HistoryElement> DerefMut for BudgetedHistory<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.as_mut_slice()
    }
}

impl<T: HistoryElement> Default for BudgetedHistory<T> {
    fn default() -> Self {
        Self::from_slice(&[]).expect("empty history reserves zero bytes")
    }
}
impl<T: HistoryElement + std::fmt::Debug> std::fmt::Debug for BudgetedHistory<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.as_slice().fmt(f)
    }
}
impl<T: HistoryElement + PartialEq> PartialEq<Vec<T>> for BudgetedHistory<T> {
    fn eq(&self, other: &Vec<T>) -> bool {
        self.as_slice() == other.as_slice()
    }
}
impl<'a, T: HistoryElement> IntoIterator for &'a BudgetedHistory<T> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.as_slice().iter()
    }
}
#[cfg(test)]
impl<T: HistoryElement> BudgetedHistory<T> {
    pub(crate) fn heap_capacity(&self) -> usize {
        match &self.storage {
            Storage::Heap { values, .. } => values.capacity(),
            _ => 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn numeric_history_spills_on_shared_budget_and_preserves_float_bits() {
        let budget = HeapBudget::new(32);
        let heap = NumericHistory::filled_with_budget(4, 1.0, budget.clone()).unwrap();
        assert_eq!(budget.used_bytes(), 32);
        let mut disk = NumericHistory::filled_with_budget(4, f64::NAN, budget.clone()).unwrap();
        let path = disk.disk_path().unwrap().to_path_buf();
        let bits = [
            (-0.0f64).to_bits(),
            0x7ff8000000000123,
            1.0f64.to_bits(),
            (-123.45f64).to_bits(),
        ];
        for (index, bits) in bits.iter().enumerate() {
            disk[index] = f64::from_bits(*bits);
        }
        assert_eq!(disk.iter().map(|v| v.to_bits()).collect::<Vec<_>>(), bits);
        let shared = std::sync::Arc::new(disk);
        let clone = shared.clone();
        drop(shared);
        assert!(path.exists());
        assert_eq!(clone[0].to_bits(), bits[0]);
        drop(clone);
        assert!(!path.exists());
        drop(heap);
        assert_eq!(budget.used_bytes(), 0);
    }
    #[test]
    fn numeric_history_rejects_overflow_without_reserving_heap() {
        let budget = HeapBudget::new(32);
        assert!(NumericHistory::filled_with_budget(usize::MAX, 0.0, budget.clone()).is_err());
        assert_eq!(budget.used_bytes(), 0);
    }
}
#[test]
fn mapped_row_history_preserves_large_positions() {
    let values = [0usize, usize::MAX, 9_007_199_254_740_993usize];
    let output = RowHistory::filled_with_budget(3, 0, HeapBudget::new(0)).unwrap();
    let mut output = output;
    output.as_mut_slice().copy_from_slice(&values);
    assert_eq!(output.as_slice(), &values);
    let path = output.disk_path().unwrap().to_path_buf();
    drop(output);
    assert!(!path.exists());
}
