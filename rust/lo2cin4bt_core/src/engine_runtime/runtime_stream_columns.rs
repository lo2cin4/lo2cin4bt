//! Immutable source columns. Owned bars are made only by consumers that need them.
use super::*;

pub(super) struct ColumnarSourceBars<'a> {
    pub stream_id: &'a str,
    pub sequence: &'a [u64],
    pub open_timestamps: &'a StringColumn,
    pub close_timestamps: &'a StringColumn,
    pub available_timestamps: &'a StringColumn,
    pub session_labels: &'a StringColumn,
    pub open: ArrowColumn,
    pub high: ArrowColumn,
    pub low: ArrowColumn,
    pub close: ArrowColumn,
    pub volume: ArrowColumn,
}

impl ColumnarSourceBars<'_> {
    pub fn rows(&self) -> impl Iterator<Item = SourceBarView<'_>> {
        // Typed table preflight and row-key equality have proved all lengths
        // and nullability. Walk each immutable column's chunks once.
        let prices = self.open.f64().expect("validated price type").iter().flatten()
            .zip(self.high.f64().expect("validated price type").iter().flatten())
            .zip(self.low.f64().expect("validated price type").iter().flatten())
            .zip(self.close.f64().expect("validated price type").iter().flatten())
            .zip(self.volume.f64().expect("validated numeric type").iter().flatten());
        self.sequence.iter().copied().zip(self.open_timestamps.iter().flatten())
            .zip(self.close_timestamps.iter().flatten())
            .zip(self.available_timestamps.iter().flatten())
            .zip(self.session_labels.iter().flatten()).zip(prices)
            .map(|(((((sequence, open_time), close_time), available_time), session_label),
                ((((open, high), low), close), volume))| {
                SourceBarView { stream_id: self.stream_id,
                    external_execution_sequence: sequence, bar_open_timestamp: open_time,
                    event_timestamp: close_time, available_timestamp: available_time, session_label,
                    open, high, low, close, volume }
            })
    }
}

pub(super) fn direct_prepared_decision(bar: SourceBarView<'_>, next: Option<usize>) -> PreparedDecisionBar {
    PreparedDecisionBar { stream_id: bar.stream_id.to_string(),
        bar_open_timestamp: bar.bar_open_timestamp.to_string(), event_timestamp: bar.event_timestamp.to_string(),
        available_timestamp: bar.available_timestamp.to_string(), session_label: bar.session_label.to_string(),
        open: bar.open, high: bar.high, low: bar.low, close: bar.close, volume: bar.volume,
        source_count: 1, source_first_execution_sequence: bar.external_execution_sequence,
        source_execution_sequence: bar.external_execution_sequence, aggregation_lineage: Vec::new(),
        next_execution_index: next }
}
