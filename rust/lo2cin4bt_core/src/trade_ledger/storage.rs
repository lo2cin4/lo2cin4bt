//! Bounded ledger state and owned complete row sources, using the same kernel.
use super::*;
use crate::result_validator::{JsonLinesResultRows,JsonLinesResultWriter};
use rusqlite::{Connection,params};

const CACHE_BYTES:usize=8*1024*1024;
const CACHE_ROWS:usize=1024;
const ROW_BYTES:usize=1024*1024;

#[derive(Debug)]
pub(super) enum CycleStore {
    Inline(Vec<Cycle>),
    Disk(Box<DiskCycles>),
}
#[derive(Debug)]
pub(super) struct DiskCycles {
    connection:Connection,
    cache:BTreeMap<usize,(Cycle,usize)>,
    cache_bytes:usize,
    count:usize,
    _file:tempfile::NamedTempFile,
}
impl CycleStore {
    pub fn inline()->Self {Self::Inline(Vec::new())}
    pub fn disk()->Result<Self,LedgerError> {
        let file=tempfile::NamedTempFile::new().map_err(|e|fail(e.to_string()))?;
        let connection=Connection::open(file.path()).map_err(|e|fail(e.to_string()))?;
        connection.execute_batch("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA temp_store=FILE; PRAGMA cache_size=-2048; PRAGMA mmap_size=0; CREATE TABLE cycles(position INTEGER PRIMARY KEY,payload BLOB NOT NULL); BEGIN")
            .map_err(|e|fail(e.to_string()))?;
        Ok(Self::Disk(Box::new(DiskCycles {connection,cache:BTreeMap::new(),cache_bytes:0,count:0,_file:file})))
    }
    pub fn len(&self)->usize {match self {Self::Inline(rows)=>rows.len(),Self::Disk(store)=>store.count}}
    pub fn get(&self,position:usize)->Result<Cycle,LedgerError> {
        if position>=self.len() {return Err(fail("unknown cycle position"));}
        match self {
            Self::Inline(rows)=>Ok(rows[position].clone()),
            Self::Disk(store)=>{
                if let Some((cycle,_))=store.cache.get(&position) {return Ok(cycle.clone());}
                let bytes:Vec<u8>=store.connection.prepare_cached("SELECT payload FROM cycles WHERE position=?1 AND length(payload)<=1048576")
                    .map_err(|e|fail(e.to_string()))?.query_row([position as i64],|row|row.get(0)).map_err(|e|fail(e.to_string()))?;
                serde_json::from_slice(&bytes).map_err(|e|fail(e.to_string()))
            }
        }
    }
    pub fn put(&mut self,position:usize,cycle:Cycle)->Result<(),LedgerError> {
        if position>=self.len() {return Err(fail("unknown cycle position"));}
        match self {
            Self::Inline(rows)=>{rows[position]=cycle;Ok(())},
            Self::Disk(store)=>{
                let size=crate::engine_service::serialized_json_size(&cycle).map_err(|e|fail(e.to_string()))?;
                if size>ROW_BYTES {return Err(fail("cycle row byte budget exceeded"));}
                let retained=size.checked_mul(4).and_then(|n|n.checked_add(512)).ok_or_else(||fail("cycle cache budget overflow"))?;
                if retained>CACHE_BYTES {return Err(fail("cycle cache byte budget exceeded"));}
                if let Some((_,bytes))=store.cache.remove(&position) {store.cache_bytes-=bytes;}
                while store.cache.len()>=CACHE_ROWS || store.cache_bytes+retained>CACHE_BYTES {
                    let key=*store.cache.first_key_value().ok_or_else(||fail("cycle cache eviction invariant"))?.0;
                    let (old,bytes)=store.cache.remove(&key).unwrap();store.cache_bytes-=bytes;
                    let payload=serde_json::to_vec(&old).map_err(|e|fail(e.to_string()))?;
                    store.connection.prepare_cached("INSERT INTO cycles(position,payload) VALUES(?1,?2) ON CONFLICT(position) DO UPDATE SET payload=excluded.payload")
                        .map_err(|e|fail(e.to_string()))?.execute(params![key as i64,payload]).map_err(|e|fail(e.to_string()))?;
                }
                store.cache_bytes+=retained;store.cache.insert(position,(cycle,retained));Ok(())
            }
        }
    }
    pub fn push(&mut self,cycle:Cycle)->Result<(),LedgerError> {
        match self {
            Self::Inline(rows)=>{rows.push(cycle);Ok(())},
            Self::Disk(store)=>{let position=store.count;store.count=store.count.checked_add(1).ok_or_else(||fail("cycle count overflow"))?;
                if store.count>i64::MAX as usize {return Err(fail("cycle count outside SQLite range"));}
                self.put(position,cycle)
            },
        }
    }
    #[cfg(test)]
    pub fn retained_cache(&self)->(usize,usize) {
        match self {Self::Inline(rows)=>(rows.len(),0),Self::Disk(store)=>(store.cache.len(),store.cache_bytes)}
    }
    pub fn iter(&self)->impl Iterator<Item=Result<Cycle,LedgerError>>+'_ {(0..self.len()).map(|position|self.get(position))}
}

pub(super) struct StagedOutputs {
    pub cycles:JsonLinesResultWriter,
    pub fills:JsonLinesResultWriter,
    pub pnl:JsonLinesResultWriter,
    pub fill_count:usize,
    pub pnl_count:usize,
    pub ids:crate::result_validator::identity_index::ValidationIdentityIndex,
    pub directory:tempfile::TempDir,
}
impl std::fmt::Debug for StagedOutputs {
    fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result {
        f.debug_struct("StagedLedgerOutputs").field("fills",&self.fill_count).field("pnl",&self.pnl_count).finish()
    }
}
impl StagedOutputs {
    pub fn new()->Result<Self,LedgerError> {
        let directory=tempfile::tempdir().map_err(|e|fail(e.to_string()))?;
        let create=|name:&str|JsonLinesResultWriter::create(directory.path().join(name),ROW_BYTES).map_err(|e|fail(e.0));
        Ok(Self {cycles:create("cycles.jsonl")?,fills:create("fills.jsonl")?,pnl:create("pnl.jsonl")?,
            fill_count:0,pnl_count:0,ids:crate::result_validator::identity_index::ValidationIdentityIndex::new().map_err(|e|fail(e.0))?,directory})
    }
}
#[derive(Debug)]
pub(crate) struct LedgerSourceTables {
    pub cycles:JsonLinesResultRows,
    pub fills:JsonLinesResultRows,
    pub summary:Rows,
    pub pnl:JsonLinesResultRows,
    _directory:tempfile::TempDir,
}
#[cfg(test)]
impl LedgerSourceTables {
    pub fn view(&self)->LedgerSourceView<'_> {
        LedgerSourceView {cycles:&self.cycles,fills:&self.fills,summary:&self.summary,pnl:Some(&self.pnl)}
    }
}
#[derive(Debug)]
#[expect(clippy::large_enum_variant, reason = "Keep materialized and streamed route payloads owned by the existing transfer boundary")]
pub(crate) enum LedgerOutput {
    Inline(LedgerTables),
    Staged(LedgerSourceTables),
}
impl LedgerOutput {
    pub fn into_inline(self)->Result<LedgerTables,LedgerError> {
        match self {Self::Inline(tables)=>Ok(tables),Self::Staged(_)=>Err(fail("staged ledger requires complete row sources"))}
    }
}

impl AssetTradeLedger {
    /// Materialized result APIs start inline. Only the working history spills,
    /// while account state, owner indices and valuation order stay unchanged.
    pub(crate) fn new_spillable(start: f64) -> Result<Self, LedgerError> {
        let mut ledger = Self::new(start)?;
        ledger.spillable = true;
        Ok(ledger)
    }

    pub(super) fn spill_or_fail(&mut self, message: &str) -> Result<(), LedgerError> {
        // A partial migration must never be published, even on an I/O error.
        self.resource_failed = true;
        if !self.spillable {
            return Err(fail(message));
        }
        let mut out = StagedOutputs::new()?;
        let mut cycles = CycleStore::disk()?;
        let CycleStore::Inline(history) = std::mem::replace(&mut self.cycles, CycleStore::inline())
        else {
            return Err(fail("ledger already staged"));
        };
        for cycle in history {
            cycles.push(cycle)?;
        }
        // Orders are registered before any of their rows are appended, so
        // transfer the full identity set even when spilling mid-execution.
        for id in std::mem::take(&mut self.fill_ids) {
            if !out.ids.insert("fills", &id, 1).map_err(|e| fail(e.0))? {
                return Err(fail("duplicate staged fill"));
            }
        }
        out.fill_count = self.fills.len();
        out.pnl_count = self.marks.rows.len();
        for row in std::mem::take(&mut self.fills) {
            out.fills.append(&row).map_err(|e| fail(e.0))?;
        }
        for row in std::mem::take(&mut self.marks.rows) {
            out.pnl.append(&row).map_err(|e| fail(e.0))?;
        }
        self.cycles = cycles;
        self.staged = Some(out);
        self.retained_bytes = 0;
        self.resource_failed = false;
        Ok(())
    }

    pub(crate) fn new_staged(start:f64)->Result<Self,LedgerError> {
        let mut ledger=Self::new(start)?;
        ledger.cycles=CycleStore::disk()?;ledger.staged=Some(StagedOutputs::new()?);Ok(ledger)
    }
    pub(super) fn fill_count(&self)->usize {self.staged.as_ref().map_or(self.fills.len(),|out|out.fill_count)}
    pub(super) fn pnl_count(&self)->usize {self.staged.as_ref().map_or(self.marks.rows.len(),|out|out.pnl_count)}
    pub(super) fn register_fill(&mut self,id:&str)->Result<bool,LedgerError> {
        match self.staged.as_ref() {
            Some(out)=>out.ids.insert("fills",id,1).map_err(|e|fail(e.0)),
            None=>Ok(self.fill_ids.insert(id.to_owned())),
        }
    }
    pub(super) fn append_fill(&mut self,row:BTreeMap<String,Value>)->Result<(),LedgerError> {
        self.reserve_row(&row)?;
        match self.staged.as_mut() {
            Some(out)=>{out.fills.append(&row).map_err(|e|fail(e.0))?;out.fill_count+=1;},
            None=>self.fills.push(row),
        }
        Ok(())
    }
    pub(super) fn append_pnl(&mut self,row:BTreeMap<String,Value>)->Result<(),LedgerError> {
        self.reserve_row(&row)?;
        match self.staged.as_mut() {
            Some(out)=>{out.pnl.append(&row).map_err(|e|fail(e.0))?;out.pnl_count+=1;},
            None=>self.marks.rows.push(row),
        }
        Ok(())
    }
    pub(crate) fn finish_output(mut self,equity:f64,canceled:&dyn Fn()->bool,progress:&dyn Fn(usize))->Result<LedgerOutput,LedgerError> {
        let summary=self.finish_summary_with_control(equity,canceled)?;
        if self.staged.is_none() || self.spillable {
            let cycles = self.cycles.iter().map(|cycle| {
                if canceled() { return Err(fail("canceled")); }
                cycle_row(cycle?)
            }).collect::<Result<Rows, LedgerError>>()?;
            // Only materialize at the Vec-based return boundary. Replay the
            // sealed rows through the same byte/count/digest verifier.
            if let Some(out) = self.staged.take() {
                let read = |writer: JsonLinesResultWriter| -> Result<Rows, LedgerError> {
                    let source = writer.finish().map_err(|e| fail(e.0))?;
                    let mut rows = Vec::with_capacity(source.expected_rows);
                    source.visit_typed_rows(canceled, &mut |row, _| {
                        rows.push(row);
                        Ok(())
                    }).map_err(|e| fail(e.0))?;
                    Ok(rows)
                };
                self.fills = read(out.fills)?;
                self.marks.rows = read(out.pnl)?;
            }
            return Ok(LedgerOutput::Inline(LedgerTables {
                cycles, fills: self.fills, summary: vec![summary], pnl: self.marks.rows,
            }));
        }
        let StagedOutputs {mut cycles,fills,pnl,directory,..}=self.staged.take().unwrap();
        let mut written=0;
        for cycle in self.cycles.iter() {
            if canceled() {return Err(fail("canceled"));}
            cycles.append(&cycle_row(cycle?)?).map_err(|e|fail(e.0))?;
            written+=1;if written%1024==0 {progress(written);}
        }
        progress(written);
        if canceled() {return Err(fail("canceled"));}
        Ok(LedgerOutput::Staged(LedgerSourceTables {
            cycles:cycles.finish().map_err(|e|fail(e.0))?,fills:fills.finish().map_err(|e|fail(e.0))?,
            pnl:pnl.finish().map_err(|e|fail(e.0))?,summary:vec![summary],_directory:directory,
        }))
    }
}
