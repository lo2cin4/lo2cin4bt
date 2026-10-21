//! Repeatable canonical rows for the shared result validator.
use super::ResultValidationError;
use serde_json::Value;
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
pub type ResultRow = BTreeMap<String, Value>;

pub trait ResultRowSource {
    fn row_count(&self) -> usize;
    fn visit(&self, visitor: &mut dyn FnMut(&ResultRow) -> Result<(), ResultValidationError>)
        -> Result<(), ResultValidationError>;

    fn visit_hash_rows(
        &self,
        visitor: &mut dyn FnMut(&[u8]) -> Result<(), ResultValidationError>,
    ) -> Result<(), ResultValidationError> {
        self.visit(&mut |row| {
            let bytes = serde_json::to_vec(row)
                .map_err(|error| ResultValidationError(error.to_string()))?;
            visitor(&bytes)
        })
    }
}

pub struct SliceResultRows<'a>(pub &'a [ResultRow]);
impl ResultRowSource for SliceResultRows<'_> {
    fn row_count(&self) -> usize { self.0.len() }
    fn visit(&self, visitor: &mut dyn FnMut(&ResultRow) -> Result<(), ResultValidationError>)
        -> Result<(), ResultValidationError> {
        self.0.iter().try_for_each(visitor)
    }
}

#[derive(Debug)]
pub struct JsonLinesResultRows {
    pub path: PathBuf,
    pub expected_rows: usize,
    pub max_row_bytes: usize,
    content_digest: std::sync::Mutex<Option<String>>,
    sealed_file_bytes: Option<u64>,
    canonical_rows: bool,
}
impl JsonLinesResultRows {
    pub(crate) fn rebase_after_directory_move(&mut self,old:&std::path::Path,new:&std::path::Path)->Result<(),ResultValidationError> {
        let relative=self.path.strip_prefix(old).map_err(|_|ResultValidationError("source path escaped relocated directory".into()))?;
        self.path=new.join(relative);
        // Keep the original expected count, byte limit and digest. A move must
        // never grant permission to accept different financial content.
        Ok(())
    }
    pub fn new(path: PathBuf, expected_rows: usize, max_row_bytes: usize) -> Self {
        Self { path, expected_rows, max_row_bytes, content_digest: std::sync::Mutex::new(None), sealed_file_bytes:None, canonical_rows: false }
    }
}
impl ResultRowSource for JsonLinesResultRows {
    fn row_count(&self) -> usize { self.expected_rows }
    fn visit(&self, visitor: &mut dyn FnMut(&ResultRow) -> Result<(), ResultValidationError>)
        -> Result<(), ResultValidationError> {
        self.visit_typed_rows::<ResultRow>(&||false,&mut |row,_| visitor(&row))
    }

    fn visit_hash_rows(
        &self,
        visitor: &mut dyn FnMut(&[u8]) -> Result<(), ResultValidationError>,
    ) -> Result<(), ResultValidationError> {
        if self.canonical_rows {
            self.visit_serialized_rows(&|| false, &mut |bytes| {
                let row = bytes.strip_suffix(b"\n")
                    .ok_or_else(|| ResultValidationError("canonical result row missing newline".into()))?;
                visitor(row)
            })
        } else {
            self.visit(&mut |row| {
                let bytes = serde_json::to_vec(row)
                    .map_err(|error| ResultValidationError(error.to_string()))?;
                visitor(&bytes)
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    #[test]
    fn canonical_hash_rows_require_pure_writer_seal() {
        let directory = tempfile::tempdir().unwrap();
        let row = BTreeMap::from([
            ("nested".into(), serde_json::json!({"界\"\n": [null, -0.0, u64::MAX, 5e-324]})),
        ]);
        let mut writer = JsonLinesResultWriter::create(directory.path().join("pure.jsonl"), 4096).unwrap();
        writer.append(&row).unwrap();
        let pure = writer.finish().unwrap();
        assert!(pure.canonical_rows);
        let mut actual = Vec::new();
        pure.visit_hash_rows(&mut |bytes| { actual.extend_from_slice(bytes); Ok(()) }).unwrap();
        assert_eq!(actual, serde_json::to_vec(&row).unwrap());
        let mut mixed = JsonLinesResultWriter::create(directory.path().join("mixed.jsonl"), 4096).unwrap();
        mixed.append(&row).unwrap();
        mixed.append_serializable(&row).unwrap();
        assert!(!mixed.finish().unwrap().canonical_rows);
        assert!(!JsonLinesResultRows::new(pure.path.clone(), 1, 4096).canonical_rows);
    }

    fn hash_source(source: &dyn ResultRowSource) -> Result<String, ResultValidationError> {
        super::super::hash_row_sources_with_progress("schema\"界\n", &BTreeMap::from([
            ("table\"界\n", source), ("empty", &SliceResultRows(&[]) as &dyn ResultRowSource),
        ]), &|_| {})
    }

    #[test]
    fn canonical_hash_matches_slice_mixed_typed_and_unsealed_sources() {
        #[derive(serde::Serialize)]
        struct TypedRow { z: serde_json::Value, a: serde_json::Value }
        let row = BTreeMap::from([
            ("a".into(), serde_json::json!(-0.0)),
            ("z".into(), serde_json::json!({"界\n\"": [u64::MAX, 5e-324, 1.2345678901234567]})),
        ]);
        let rows = vec![row.clone(), row.clone()];
        let expected = hash_source(&SliceResultRows(&rows)).unwrap();
        let directory = tempfile::tempdir().unwrap();
        for mode in ["pure", "mixed", "typed"] {
            let mut writer = JsonLinesResultWriter::create(directory.path().join(mode), 4096).unwrap();
            if mode == "typed" {
                for _ in 0..2 { writer.append_serializable(&TypedRow { z: row["z"].clone(), a: row["a"].clone() }).unwrap(); }
            } else {
                writer.append(&row).unwrap();
                if mode == "mixed" { writer.append_serializable(&row).unwrap(); }
                else { writer.append(&row).unwrap(); }
            }
            let source = writer.finish().unwrap();
            assert_eq!(hash_source(&source).unwrap(), expected, "{mode}");
            let unknown = JsonLinesResultRows::new(source.path.clone(), 2, 4096);
            assert_eq!(hash_source(&unknown).unwrap(), expected);
        }
    }

    #[test]
    fn canonical_hash_rejects_mutation_counts_budget_and_visitor_failure() {
        let directory = tempfile::tempdir().unwrap();
        let mut writer = JsonLinesResultWriter::create(directory.path().join("guarded"), 4096).unwrap();
        writer.append(&BTreeMap::from([("n".into(), serde_json::json!(12))])).unwrap();
        let mut source = writer.finish().unwrap();
        assert_eq!(source.visit_hash_rows(&mut |_| Err(ResultValidationError("canceled".into()))).unwrap_err().0, "canceled");
        source.expected_rows = 0;
        assert!(hash_source(&source).unwrap_err().0.contains("extra"));
        source.expected_rows = 2;
        assert!(hash_source(&source).unwrap_err().0.contains("missing"));
        source.expected_rows = 1;
        source.max_row_bytes = 2;
        assert!(hash_source(&source).unwrap_err().0.contains("byte budget"));
        source.max_row_bytes = 4096;
        let original = std::fs::read(&source.path).unwrap();
        std::fs::write(&source.path, b"{\"n\":13}\n").unwrap();
        assert!(hash_source(&source).unwrap_err().0.contains("changed between reads"));
        for bytes in [original[..original.len()-1].to_vec(), [original.as_slice(), original.as_slice()].concat()] {
            std::fs::write(&source.path, bytes).unwrap();
            assert!(hash_source(&source).is_err());
        }
    }

    #[test]
    #[ignore = "100k matched hash component benchmark, not full resource acceptance"]
    fn canonical_hash_three_matched_repetitions() {
        let directory = tempfile::tempdir().unwrap();
        let mut writer = JsonLinesResultWriter::create(directory.path().join("benchmark"), 4096).unwrap();
        for n in 0..100_000 {
            writer.append(&BTreeMap::from([
                ("Time".into(), serde_json::json!(n)),
                ("Equity_value".into(), serde_json::json!(1000.0 + n as f64 * 0.000123)),
                ("Extension".into(), serde_json::json!({"交易\n": [u64::MAX, -0.0, 5e-324, "界\""]})),
            ])).unwrap();
        }
        let source = writer.finish().unwrap();
        let fallback = JsonLinesResultRows::new(source.path.clone(), source.expected_rows, source.max_row_bytes);
        let measure = |rows: &dyn ResultRowSource| {
            let start = std::time::Instant::now();
            let hash = hash_source(rows).unwrap();
            (start.elapsed().as_secs_f64(), hash)
        };
        let mut samples = Vec::new();
        for repetition in 0..3 {
            let (old, new) = if repetition % 2 == 0 { (measure(&fallback), measure(&source)) }
                else { let new = measure(&source); (measure(&fallback), new) };
            assert_eq!(old.1, new.1);
            samples.push(serde_json::json!({"repetition": repetition + 1, "fallback_seconds": old.0,
                "canonical_seconds": new.0, "hash": old.1}));
        }
        println!("CANONICAL_HASH_MATCHED {}", serde_json::json!({"rows": source.expected_rows,
            "samples": samples, "cache": "OS cache uncontrolled; prepared same source, alternating order",
            "full_resource_acceptance": false}));
    }
    #[test]
    fn file_rows_are_consumed_before_the_next_row_is_decoded() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        serde_json::to_writer(file.as_file_mut(), &serde_json::json!({"Time":"2024-01-01"})).unwrap();
        writeln!(file).unwrap();
        writeln!(file, "invalid-json").unwrap();
        file.flush().unwrap();
        let source = JsonLinesResultRows::new(file.path().into(), 2, 1024);
        let mut seen = 0;
        assert!(source.visit(&mut |_| { seen += 1; Ok(()) }).is_err());
        assert_eq!(seen, 1, "file adapter loads future rows before consuming current row");
    }
}

#[cfg(test)]
mod stream_validation_tests {
    use super::*;
    use crate::result_validator::{ResultTableSourceView, validate_result_table_sources_with_progress};
    use serde_json::json;
    use sha2::{Digest,Sha256};
    use std::io::Write;

    fn file_rows(rows: &[ResultRow]) -> (tempfile::NamedTempFile, JsonLinesResultRows) {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        for row in rows {
            serde_json::to_writer(file.as_file_mut(), row).unwrap();
            writeln!(file).unwrap();
        }
        file.flush().unwrap();
        let source = JsonLinesResultRows::new(file.path().into(), rows.len(), 4096);
        (file,source)
    }

    fn validate_source(equity: &dyn ResultRowSource, execution: &dyn ResultRowSource,
        ledger: Option<crate::trade_ledger::LedgerTableView<'_>>)
        -> Result<crate::result_validator::ResultValidationReport, ResultValidationError> {
        let empty = SliceResultRows(&[]);
        validate_result_table_sources_with_progress(ResultTableSourceView {
            result_schema_version:"rust_timeline_result_tables.v1",
            equity_curve:equity, execution_equity_curve:execution,
            holdings:&empty, rebalance_audit:&empty, rebalance_trades:&empty,
            risk_gate_events:&empty, settlements:&empty, asset_ledger:ledger,
        }, &|_|{})
    }

    #[test]
    fn file_validation_preserves_exact_hash_and_rejects_late_order_and_cash_errors() {
        let mut rows = (0..4097).map(|i| BTreeMap::from([
            ("Time".into(),json!(chrono::DateTime::from_timestamp(i*60,0).unwrap().format("%Y-%m-%dT%H:%M:%SZ").to_string())),
            ("Equity_value".into(),json!(1000.0+i as f64)),
            ("Cash_weight".into(),json!(1.0)),
            ("Weight_AAA".into(),json!(0.0)),
            ("Trade_cost".into(),json!(0.0)),
            ("Borrow_cost".into(),json!(0.0)),
            ("Extension".into(),json!(["交易\\\"\n",true,null,u64::MAX,-7,1.234567890123])),
        ])).collect::<Vec<ResultRow>>();
        let (_file, source) = file_rows(&rows);
        let actual = validate_source(&source,&source,None).unwrap();
        let empty: Vec<ResultRow> = Vec::new();
        let tables = BTreeMap::from([
            ("equity_curve",rows.as_slice()), ("execution_equity_curve",rows.as_slice()),
            ("holdings",empty.as_slice()), ("rebalance_audit",empty.as_slice()),
            ("rebalance_trades",empty.as_slice()), ("risk_gate_events",empty.as_slice()),
            ("settlements",empty.as_slice()),
        ]);
        let bytes = serde_json::to_vec(&("rust_timeline_result_tables.v1",tables)).unwrap();
        assert_eq!(actual.result_hash,format!("{:x}",Sha256::digest(bytes)));
        assert_eq!(actual.table_row_counts["equity_curve"],4097);
        assert_eq!(serde_json::to_value(&actual).unwrap(),serde_json::to_value(validate_source(&source,&source,None).unwrap()).unwrap());
        let first_time = rows[0]["Time"].clone();
        rows[4096].insert("Time".into(),first_time);
        let (_bad_file,bad) = file_rows(&rows);
        let error = validate_source(&bad,&bad,None).unwrap_err();
        assert!(error.0.contains("event_ordering"));
        rows[4096].insert("Time".into(),json!("2099-01-01T00:00:00Z"));
        rows[4096].insert("Cash_weight".into(),json!(0.5));
        let (_cash_file,cash) = file_rows(&rows);
        assert!(validate_source(&cash,&cash,None).unwrap_err().0.contains("cash_position_reconciliation"));
    }

    #[test]
    fn file_reader_enforces_counts_bytes_and_immediate_visitor_failure() {
        let rows = vec![BTreeMap::from([("Text".into(),json!("a".repeat(256)))])];
        let (_file,mut source) = file_rows(&rows);
        source.max_row_bytes = 32;
        let mut seen=0;
        assert!(source.visit(&mut |_| {seen+=1;Ok(())}).unwrap_err().0.contains("byte budget"));
        assert_eq!(seen,0);
        source.max_row_bytes=4096;
        source.expected_rows=0;
        assert!(source.visit(&mut |_| Ok(())).unwrap_err().0.contains("extra"));
        source.expected_rows=2;
        assert!(source.visit(&mut |_| Ok(())).unwrap_err().0.contains("missing"));
        source.expected_rows=1;
        let error=source.visit(&mut |_| Err(ResultValidationError("canceled".into()))).unwrap_err();
        assert_eq!(error.0,"canceled");
        source.path=source.path.with_extension("missing");
        assert!(source.visit(&mut |_| Ok(())).is_err());
    }

    #[test]
    fn file_nav_keeps_independent_ledger_reconciliation() {
        use crate::timeline::{run_timeline_accounting,TimelineAccountingInput,TimelineAccountingConfig,TimelineCheckpointInput};
        let summary=run_timeline_accounting(TimelineAccountingInput {
            config:TimelineAccountingConfig::default(),
            checkpoints:vec![TimelineCheckpointInput {
                date:"2024-01-01".into(),phase:"open".into(),returns:BTreeMap::new(),actions:Vec::new(),
            },TimelineCheckpointInput {
                date:"2024-01-02".into(),phase:"open".into(),returns:BTreeMap::new(),actions:Vec::new(),
            }],
        }).unwrap();
        let tables=summary.result_tables;
        let (_eq_file,eq)=file_rows(&tables.equity_curve);
        let (_ex_file,ex)=file_rows(&tables.execution_equity_curve);
        let ledger=crate::trade_ledger::LedgerTableView {
            cycles:&tables.asset_trade_ledger,fills:&tables.asset_fill_ledger,
            summary:&tables.asset_ledger_summary,pnl:Some(&tables.asset_pnl_ledger),
        };
        let actual=validate_source(&eq,&ex,Some(ledger)).unwrap();
        assert_eq!(serde_json::to_value(actual).unwrap(),serde_json::to_value(summary.result_validation).unwrap());
        let mut bad=tables.execution_equity_curve.clone();
        let equity=bad[0]["Equity_value"].as_f64().unwrap();
        bad[0].insert("Equity_value".into(),json!(equity+1.0));
        let (_bad_file,bad)=file_rows(&bad);
        assert!(validate_source(&eq,&bad,Some(ledger)).unwrap_err().0.contains("valuation P&L/NAV"));
    }
}

#[cfg(test)]
mod stable_source_tests {
    use super::*;
    use std::io::Write;
    #[test]
    fn file_source_rejects_same_count_same_size_mutation_between_checks_and_hash() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        serde_json::to_writer(file.as_file_mut(), &serde_json::json!({"Amount":1000})).unwrap();
        writeln!(file).unwrap();
        file.flush().unwrap();
        let source = JsonLinesResultRows::new(file.path().into(),1,4096);
        source.visit(&mut |_| Ok(())).unwrap();
        let mut changed = std::fs::File::create(file.path()).unwrap();
        serde_json::to_writer(&mut changed, &serde_json::json!({"Amount":1001})).unwrap();
        writeln!(changed).unwrap();
        changed.flush().unwrap();
        assert!(source.visit(&mut |_| Ok(())).unwrap_err().0.contains("changed between reads"));
    }
}

/// Lossless internal spool, consumed by the canonical validator before publication.
/// Failed or unfinished writers cannot return an accepted row source.
pub struct JsonLinesResultWriter {
    path: PathBuf, writer: std::io::BufWriter<std::fs::File>,
    digest: sha2::Sha256, rows: usize, max_row_bytes: usize, failed: bool,
    row_buffer: Vec<u8>,
    canonical_rows: bool,
}
impl JsonLinesResultWriter {
    pub fn create(path: PathBuf, max_row_bytes: usize) -> Result<Self, ResultValidationError> {
        use sha2::Digest;
        if max_row_bytes == 0 || max_row_bytes == usize::MAX {
            return Err(ResultValidationError("invalid row byte budget".into()));
        }
        let file = std::fs::OpenOptions::new().write(true).create_new(true).open(&path)
            .map_err(|e| ResultValidationError(e.to_string()))?;
        Ok(Self {path, writer:std::io::BufWriter::with_capacity(64*1024,file),
            digest:sha2::Sha256::new(),rows:0,max_row_bytes,failed:false,row_buffer:Vec::new(),canonical_rows:true})
    }
    pub fn append(&mut self, row: &ResultRow) -> Result<(), ResultValidationError> {
        self.append_row(row)
    }
    pub fn append_serializable<T:serde::Serialize>(&mut self, row:&T)->Result<(),ResultValidationError> {
        self.canonical_rows = false;
        self.append_row(row)
    }

    fn append_row<T: serde::Serialize>(&mut self, row: &T) -> Result<(), ResultValidationError> {
        use std::io::Write;
        if self.failed { return Err(ResultValidationError("result spool writer failed".into())); }
        use sha2::Digest;
        self.row_buffer.clear();
        let mut limited = RowBudgetWriter {buffer: &mut self.row_buffer,
            limit: self.max_row_bytes};
        let result = serde_json::to_writer(&mut limited, row)
            .map_err(|e| ResultValidationError(e.to_string()))
            .and_then(|_| limited.write_all(b"\n").map_err(|e| ResultValidationError(e.to_string())))
            .and_then(|_| self.writer.write_all(&self.row_buffer)
                .map_err(|e| ResultValidationError(e.to_string())))
            .map(|_| self.digest.update(&self.row_buffer));
        if result.is_err() { self.failed=true; } else { self.rows+=1; }
        result
    }
    pub fn finish(mut self) -> Result<JsonLinesResultRows, ResultValidationError> {
        use std::io::Write;
        use sha2::Digest;
        if self.failed { return Err(ResultValidationError("result spool writer failed".into())); }
        self.writer.flush().map_err(|e| ResultValidationError(e.to_string()))?;
        let sealed_file_bytes=self.writer.get_ref().metadata().map_err(|e|ResultValidationError(e.to_string()))?.len();
        let mut source = JsonLinesResultRows::new(self.path,self.rows,self.max_row_bytes);
        source.sealed_file_bytes=Some(sealed_file_bytes);
        source.canonical_rows = self.canonical_rows;
        *source.content_digest.lock().map_err(|_| ResultValidationError("result source digest lock poisoned".into()))? = Some(format!("{:x}",self.digest.finalize()));
        Ok(source)
    }
}
// A reusable single-row scratch buffer. Serialize completely before committing
// bytes and hashing once; failures cannot leave a partial JSON record on disk.
struct RowBudgetWriter<'a> {
    buffer: &'a mut Vec<u8>, limit: usize,
}
impl std::io::Write for RowBudgetWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.limit - self.buffer.len() {
            return Err(std::io::Error::other("result row exceeds byte budget"));
        }
        let needed = self.buffer.len() + bytes.len();
        if needed > self.buffer.capacity() {
            let capacity = self.buffer.capacity().saturating_mul(2)
                .max(needed).min(self.limit);
            self.buffer.try_reserve_exact(capacity - self.buffer.len())
                .map_err(std::io::Error::other)?;
        }
        self.buffer.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
}

#[cfg(test)]
mod spool_writer_tests {
    use super::*;
    #[test]
    fn oversized_row_does_not_persist_a_partial_record() {
        use std::io::Write;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("atomic.jsonl");
        let mut writer = JsonLinesResultWriter::create(path.clone(), 32).unwrap();
        let good = serde_json::json!({"n": 1});
        writer.append_serializable(&good).unwrap();
        assert!(writer.append_serializable(&serde_json::json!({"long": "x".repeat(128)})).is_err());
        writer.writer.flush().unwrap();
        let mut expected = serde_json::to_vec(&good).unwrap(); expected.push(b'\n');
        assert_eq!(std::fs::read(&path).unwrap(), expected, "failed row left a partial record on disk");
        assert!(writer.finish().is_err());
    }
    #[test]
    fn row_buffer_preserves_exact_bytes_at_budget_and_never_exceeds_capacity_limit() {
        for size in [0, 1, 7, 64, 512] {
            let row = serde_json::json!({"text": "界\n\"".repeat(size), "n": -0.0});
            let mut expected = serde_json::to_vec(&row).unwrap(); expected.push(b'\n');
            let directory = tempfile::tempdir().unwrap();
            let mut writer = JsonLinesResultWriter::create(directory.path().join("exact.jsonl"), expected.len()).unwrap();
            for _ in 0..3 {
                writer.append_serializable(&row).unwrap();
                assert!(writer.row_buffer.capacity() <= expected.len());
            }
            let source = writer.finish().unwrap();
            assert_eq!(std::fs::read(&source.path).unwrap(), expected.repeat(3));
            source.visit(&mut |_| Ok(())).unwrap();
            let mut smaller = JsonLinesResultWriter::create(directory.path().join("small.jsonl"), expected.len()-1).unwrap();
            assert!(smaller.append_serializable(&row).is_err());
            assert!(smaller.row_buffer.capacity() <= expected.len()-1);
            assert!(smaller.finish().is_err());
        }
    }
    #[test]
    fn spool_writer_preserves_zero_rows_and_poisoned_writer_cannot_finish() {
        let directory=tempfile::tempdir().unwrap();
        let path=directory.path().join("empty.jsonl");
        let empty=JsonLinesResultWriter::create(path,32).unwrap().finish().unwrap();
        assert_eq!(empty.row_count(),0);empty.visit(&mut |_| panic!("empty has rows")).unwrap();
        let mut writer=JsonLinesResultWriter::create(directory.path().join("partial.jsonl"),32).unwrap();
        writer.append(&BTreeMap::from([("n".into(),serde_json::json!(1))])).unwrap();
        assert!(writer.append(&BTreeMap::from([("text".into(),serde_json::json!("x".repeat(128)))])).is_err());
        assert!(writer.append(&BTreeMap::new()).is_err());
        assert!(writer.finish().is_err());
    }
}

impl JsonLinesResultRows {
    pub fn visit_typed_batches<T:serde::de::DeserializeOwned>(
        &self,max_rows:usize,max_serialized_bytes:usize,
        canceled:&dyn Fn()->bool,
        visitor:&mut dyn FnMut(Vec<T>)->Result<(),ResultValidationError>,
    )->Result<(),ResultValidationError> {
        if max_rows==0 || max_serialized_bytes==0 {return Err(ResultValidationError("invalid event batch budget".into()));}
        let mut batch=Vec::new();
        let mut bytes=0usize;
        self.visit_typed_rows::<T>(canceled,&mut |event,n| {
            if n>max_serialized_bytes {return Err(ResultValidationError("event exceeds batch byte budget".into()));}
            if !batch.is_empty() && n>max_serialized_bytes-bytes {
                visitor(std::mem::take(&mut batch))?;
                bytes=0;
                if canceled() {return Err(ResultValidationError("canceled".into()));}
            }
            batch.push(event);bytes+=n;
            if batch.len()==max_rows || bytes==max_serialized_bytes {
                visitor(std::mem::take(&mut batch))?;bytes=0;
            }
            Ok(())
        })?;
        if canceled() {return Err(ResultValidationError("canceled".into()));}
        if !batch.is_empty() {visitor(batch)?;}
        if canceled() {return Err(ResultValidationError("canceled".into()));}
        Ok(())
    }
}
#[cfg(test)]
mod typed_event_replay_tests {
    use super::*;
    use std::io::Write;
    #[test]
    fn typed_batch_delivers_prefix_before_decoding_future_rows() {
        let mut file=tempfile::NamedTempFile::new().unwrap();
        serde_json::to_writer(file.as_file_mut(),&serde_json::json!({"n":1})).unwrap();
        writeln!(file).unwrap();writeln!(file,"invalid-json").unwrap();file.flush().unwrap();
        let source=JsonLinesResultRows::new(file.path().into(),2,1024);
        let mut seen=0;
        assert!(source.visit_typed_batches::<ResultRow>(1,1024,&||false,&mut |batch| {
            seen+=batch.len();Ok(())
        }).is_err());
        assert_eq!(seen,1,"typed replay retains full history before delivering the first batch");
    }
    #[test]
    fn typed_replay_enforces_both_budgets_and_stops_at_cancel_or_sink_error() {
        let directory=tempfile::tempdir().unwrap();
        let mut writer=JsonLinesResultWriter::create(directory.path().join("typed.jsonl"),1024).unwrap();
        for n in 0..5 {writer.append_serializable(&serde_json::json!({"n":n})).unwrap();}
        let source=writer.finish().unwrap();
        let mut sizes=Vec::new();
        source.visit_typed_batches::<ResultRow>(3,16,&||false,&mut |batch| {sizes.push(batch.len());Ok(())}).unwrap();
        assert_eq!(sizes,vec![2,2,1]);
        sizes.clear();
        source.visit_typed_batches::<ResultRow>(1,1024,&||false,&mut |batch| {sizes.push(batch.len());Ok(())}).unwrap();
        assert_eq!(sizes,vec![1;5]);
        assert!(source.visit_typed_batches::<ResultRow>(3,7,&||false,&mut |_|panic!("oversize delivered")).is_err());
        assert!(source.visit_typed_batches::<ResultRow>(0,16,&||false,&mut |_|panic!("invalid budget delivered")).is_err());
        let canceled=std::cell::Cell::new(false);
        let mut seen=0;
        assert!(source.visit_typed_batches::<ResultRow>(1,1024,&||canceled.get(),&mut |batch| {
            seen+=batch.len();canceled.set(true);Ok(())
        }).is_err());
        assert_eq!(seen,1);
        seen=0;
        assert!(source.visit_typed_batches::<ResultRow>(1,1024,&||false,&mut |batch| {
            seen+=batch.len();Err(ResultValidationError("sink failure".into()))
        }).is_err());assert_eq!(seen,1);
        let mut bytes=std::fs::read(&source.path).unwrap();
        let index=bytes.iter().position(|b| *b==b'0').unwrap();bytes[index]=b'9';
        std::fs::write(&source.path,bytes).unwrap();
        assert!(source.visit_typed_batches::<ResultRow>(2,1024,&||false,&mut |_|Ok(())).is_err());
    }
}

impl JsonLinesResultRows {
    pub(crate) fn visit_typed_rows<T:serde::de::DeserializeOwned>(
        &self,canceled:&dyn Fn()->bool,
        visitor:&mut dyn FnMut(T,usize)->Result<(),ResultValidationError>,
    )->Result<(),ResultValidationError> {
        self.visit_serialized_rows(canceled, &mut |bytes| {
            let row = serde_json::from_slice(bytes)
                .map_err(|error| ResultValidationError(error.to_string()))?;
            visitor(row, bytes.len())
        })
    }

    fn visit_serialized_rows(
        &self,
        canceled: &dyn Fn() -> bool,
        visitor: &mut dyn FnMut(&[u8]) -> Result<(), ResultValidationError>,
    ) -> Result<(), ResultValidationError> {
        if canceled() { return Err(ResultValidationError("canceled".into())); }
        let file = std::fs::File::open(&self.path).map_err(|e| ResultValidationError(e.to_string()))?;
        if self.sealed_file_bytes.is_some_and(|length| file.metadata().map(|m| m.len() != length).unwrap_or(true)) {
            return Err(ResultValidationError("result source changed between reads".into()));
        }
        use std::io::Read;
        if self.max_row_bytes == 0 || self.max_row_bytes == usize::MAX {
            return Err(ResultValidationError("invalid row byte budget".into()));
        }
        let mut reader = BufReader::with_capacity(64 * 1024, file);
        let mut bytes = Vec::new();
        use sha2::{Digest, Sha256};
        let mut digest = Sha256::new();
        let mut count = 0;
        let mut total_bytes = 0u64;
        loop {
            if canceled() { return Err(ResultValidationError("canceled".into())); }
            bytes.clear();
            let n = reader.by_ref().take(self.max_row_bytes as u64 + 1)
                .read_until(b'\n', &mut bytes)
                .map_err(|e| ResultValidationError(e.to_string()))?;
            if n == 0 { break; }
            if n > self.max_row_bytes {
                return Err(ResultValidationError("result row exceeds byte budget".into()));
            }
            if count == self.expected_rows {
                return Err(ResultValidationError("unexpected extra result row".into()));
            }
            digest.update(&bytes);
            total_bytes += n as u64;
            visitor(&bytes)?;
            if canceled() { return Err(ResultValidationError("canceled".into())); }
            count += 1;
        }
        if count != self.expected_rows {
            return Err(ResultValidationError("missing result rows".into()));
        }
        let actual = format!("{:x}", digest.finalize());
        if self.sealed_file_bytes.is_some_and(|length| total_bytes != length) {
            return Err(ResultValidationError("result source changed between reads".into()));
        }
        let mut expected = self.content_digest.lock()
            .map_err(|_| ResultValidationError("result source digest lock poisoned".into()))?;
        if expected.as_ref().is_some_and(|old| old != &actual) {
            return Err(ResultValidationError("result source changed between reads".into()));
        }
        *expected = Some(actual);
        Ok(())
    }
}

// Used by immutable internal projections before taking the indexed read path.
impl JsonLinesResultRows {
    pub(crate) fn verify_sealed_content(&self,canceled:&dyn Fn()->bool)->Result<(),ResultValidationError> {
        use sha2::{Digest,Sha256};
        use std::io::Read;
        if canceled() {return Err(ResultValidationError("canceled".into()));}
        let length=self.sealed_file_bytes.ok_or_else(||ResultValidationError("indexed source requires a writer seal".into()))?;
        let expected=self.content_digest.lock().map_err(|_|ResultValidationError("result source digest lock poisoned".into()))?
            .clone().ok_or_else(||ResultValidationError("indexed source requires a writer seal".into()))?;
        let mut file=std::fs::File::open(&self.path).map_err(|e|ResultValidationError(e.to_string()))?;
        if file.metadata().map_err(|e|ResultValidationError(e.to_string()))?.len()!=length {
            return Err(ResultValidationError("result source changed between reads".into()));
        }
        let mut buffer=[0u8;65536];let mut digest=Sha256::new();let mut total=0u64;
        loop {
            if canceled() {return Err(ResultValidationError("canceled".into()));}
            let limit=(length-total).saturating_add(1).min(buffer.len() as u64) as usize;
            let n=file.read(&mut buffer[..limit]).map_err(|e|ResultValidationError(e.to_string()))?;
            if n==0 {break;}
            total=total.checked_add(n as u64).ok_or_else(||ResultValidationError("source byte count overflow".into()))?;
            if total>length {return Err(ResultValidationError("result source changed between reads".into()));}
            digest.update(&buffer[..n]);
        }
        if canceled() {return Err(ResultValidationError("canceled".into()));}
        if total!=length || format!("{:x}",digest.finalize())!=expected {
            return Err(ResultValidationError("result source changed between reads".into()));
        }
        Ok(())
    }
}
#[cfg(test)]
mod sealed_content_tests {
    use super::*;
    #[test]
    fn byte_verification_requires_a_seal_and_rejects_mutation_before_delivery() {
        let directory=tempfile::tempdir().unwrap();
        let path=directory.path().join("sealed.jsonl");
        let mut writer=JsonLinesResultWriter::create(path.clone(),1024).unwrap();
        writer.append_serializable(&serde_json::json!({"amount":12.5})).unwrap();
        let source=writer.finish().unwrap();
        source.verify_sealed_content(&||false).unwrap();
        let unknown=JsonLinesResultRows::new(path.clone(),1,1024);
        assert!(unknown.verify_sealed_content(&||false).is_err(),"unsealed source admitted an internal projection");
        std::fs::write(&path,b"{\"amount\":99.5}\n").unwrap();
        assert!(source.verify_sealed_content(&||false).is_err(),"same-length changed financial bytes accepted");
    }
    #[test]
    fn byte_verification_checks_cancel_and_file_length() {
        let directory=tempfile::tempdir().unwrap();let path=directory.path().join("cancel.jsonl");
        let mut writer=JsonLinesResultWriter::create(path.clone(),1024).unwrap();
        for _ in 0..10000 {writer.append_serializable(&serde_json::json!({"amount":12.5})).unwrap();}
        let source=writer.finish().unwrap();
        assert!(source.verify_sealed_content(&||true).is_err());
        let calls=std::cell::Cell::new(0);
        assert!(source.verify_sealed_content(&||{calls.set(calls.get()+1);calls.get()>=3}).is_err(),"large scan ignored cancellation");
        let mut file=std::fs::OpenOptions::new().append(true).open(path).unwrap();
        use std::io::Write;file.write_all(b"extra").unwrap();file.flush().unwrap();
        assert!(source.verify_sealed_content(&||false).is_err());
    }
}

#[cfg(test)]
mod action_projection_benchmark {
    use super::*;
    use crate::timeline::{TimelineCheckpointEvent,event_sources::{IndexedTimelineEvents,TimelineEventSource}};
    use sha2::{Digest,Sha256};
    #[test]
    #[ignore = "read-only matched real source component benchmark, not full backtest acceptance"]
    fn real_action_projection_three_matched_repetitions() {
        let path=std::path::PathBuf::from(std::env::var("LO2CIN4BT_ACTION_BENCH_SOURCE").expect("explicit source path"));
        let expected_rows=std::env::var("LO2CIN4BT_ACTION_BENCH_ROWS").unwrap().parse().unwrap();
        let mut full=JsonLinesResultRows::new(path,expected_rows,1024*1024);
        let length=std::fs::metadata(&full.path).unwrap().len();
        let directory=tempfile::tempdir().unwrap();
        let mut writer=JsonLinesResultWriter::create(directory.path().join("actions.jsonl"),1024*1024).unwrap();
        // Validate every original row and bind its observed bytes once, outside timing.
        full.visit_typed_rows::<TimelineCheckpointEvent>(&||false,&mut |row,_| {
            if !row.actions.is_empty() {writer.append_serializable(&row)?;}Ok(())
        }).unwrap();
        assert_eq!(std::fs::metadata(&full.path).unwrap().len(),length);
        full.sealed_file_bytes=Some(length);
        let actions=writer.finish().unwrap();let indexed=IndexedTimelineEvents {full:&full,actions:&actions};
        let measure=|source:&dyn TimelineEventSource| {
            let start=std::time::Instant::now();let mut digest=Sha256::new();let mut count=0;
            source.visit_action_events(&||false,&mut |row| {
                if !row.actions.is_empty() {digest.update(serde_json::to_vec(row).unwrap());count+=row.actions.len();}Ok(())
            }).unwrap();
            (start.elapsed().as_secs_f64(),count,format!("{:x}",digest.finalize()))
        };
        let mut samples=Vec::new();
        for repetition in 0..3 {
            // Alternate order so cache and scheduling do not consistently favor a side.
            let (old,new)=if repetition%2==0 {(measure(&full),measure(&indexed))} else {let new=measure(&indexed);(measure(&full),new)};
            assert_eq!((old.1,&old.2),(new.1,&new.2));
            samples.push(serde_json::json!({"repetition":repetition+1,"full_decode_seconds":old.0,
                "sealed_index_seconds":new.0,"action_count":old.1,"action_event_hash":old.2}));
        }
        full.verify_sealed_content(&||false).unwrap();
        println!("ACTION_PROJECTION_MATCHED {}",serde_json::json!({"samples":samples,"source_rows":expected_rows,
            "source_bytes":length,"action_source_rows":actions.expected_rows,"scope":"component decode versus indexed read plus complete-byte verification",
            "cache":"same prepared source; OS cache not independently controlled; alternating order","full_backtest_pass":false}));
    }
}
