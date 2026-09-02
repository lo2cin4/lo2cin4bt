//! Strategy-NAV composition, independent of market execution and file storage.
//!
//! Inputs are complete, verified strategy observations, not chart samples. A
//! sleeve is a hypothetical divisible NAV unit; this is not order netting or
//! shared-margin execution. I/O adapters must preserve the source identities.

mod accounting;
mod alignment;
mod cash_attribution;
mod contracts;
mod diagnostics;
mod source_ledger;

pub use accounting::compose;
pub use alignment::validate_controls;
pub use contracts::*;
pub use source_ledger::closed_trades_from_ledger;

#[cfg(test)]
mod tests;
