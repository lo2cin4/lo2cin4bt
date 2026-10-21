//! Exact validation identities with a fixed SQLite page cache, never a history-sized heap map.
use super::ResultValidationError;
use rusqlite::{Connection, OptionalExtension, params};
pub(crate) struct ValidationIdentityIndex {
    connection: Connection,
    _file: tempfile::NamedTempFile,
}
fn err(e:impl std::fmt::Display)->ResultValidationError { ResultValidationError(format!("validation identity index: {e}")) }
impl ValidationIdentityIndex {
    pub fn new()->Result<Self,ResultValidationError> {
        let file=tempfile::NamedTempFile::new().map_err(err)?;
        let connection=Connection::open(file.path()).map_err(err)?;
        connection.execute_batch("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA temp_store=FILE; PRAGMA cache_size=-2048; PRAGMA mmap_size=0; CREATE TABLE identities(domain TEXT NOT NULL,key TEXT NOT NULL,value INTEGER NOT NULL,payload BLOB,PRIMARY KEY(domain,key)) WITHOUT ROWID; BEGIN").map_err(err)?;
        Ok(Self {connection,_file:file})
    }
    fn check(domain:&str,key:&str)->Result<(),ResultValidationError> {
        if domain.len()>64 || key.len()>65536 { return Err(err("identity byte budget exceeded")); } Ok(())
    }
    pub fn insert(&self,domain:&str,key:&str,value:usize)->Result<bool,ResultValidationError> {
        Self::check(domain,key)?;let value=i64::try_from(value).map_err(err)?;
        Ok(self.connection.execute("INSERT OR IGNORE INTO identities(domain,key,value) VALUES(?1,?2,?3)",params![domain,key,value]).map_err(err)?==1)
    }
    pub fn increment(&self,domain:&str,key:&str)->Result<(),ResultValidationError> {
        Self::check(domain,key)?;
        let changed=self.connection.execute("INSERT INTO identities(domain,key,value) VALUES(?1,?2,1) ON CONFLICT(domain,key) DO UPDATE SET value=value+1 WHERE value<9223372036854775807",params![domain,key]).map_err(err)?;
        if changed!=1 { return Err(err("identity count overflow")); } Ok(())
    }
    pub fn position(&self,domain:&str,key:&str)->Result<Option<usize>,ResultValidationError> {
        Self::check(domain,key)?;
        let value:Option<i64>=self.connection.query_row("SELECT value FROM identities WHERE domain=?1 AND key=?2",params![domain,key],|row|row.get(0)).optional().map_err(err)?;
        value.map(|v|usize::try_from(v).map_err(err)).transpose()
    }
    pub fn contains(&self,domain:&str,key:&str)->Result<bool,ResultValidationError> {Ok(self.position(domain,key)?.is_some())}
    pub fn same_keys(&self,a:&str,b:&str)->Result<bool,ResultValidationError> {self.compare(a,b,false)}
    pub fn same_counts(&self,a:&str,b:&str)->Result<bool,ResultValidationError> {self.compare(a,b,true)}
    fn compare(&self,a:&str,b:&str,counts:bool)->Result<bool,ResultValidationError> {
        let differs:bool=self.connection.query_row("SELECT EXISTS(SELECT 1 FROM identities x WHERE x.domain=?1 AND NOT EXISTS(SELECT 1 FROM identities y WHERE y.domain=?2 AND y.key=x.key AND (?3=0 OR y.value=x.value))) OR EXISTS(SELECT 1 FROM identities y WHERE y.domain=?2 AND NOT EXISTS(SELECT 1 FROM identities x WHERE x.domain=?1 AND x.key=y.key AND (?3=0 OR x.value=y.value)))",params![a,b,counts],|row|row.get(0)).map_err(err)?;Ok(!differs)
    }
    pub fn remove(&self,domain:&str,key:&str)->Result<(),ResultValidationError> {
        Self::check(domain,key)?;self.connection.execute("DELETE FROM identities WHERE domain=?1 AND key=?2",params![domain,key]).map_err(err)?;Ok(())
    }
    pub fn f64_totals<const N:usize>(&self,domain:&str,key:&str)->Result<Option<[f64;N]>,ResultValidationError> {
        Self::check(domain,key)?;if N>64 {return Err(err("aggregate byte budget exceeded"));}
        let bytes:Option<Vec<u8>>=self.connection.query_row("SELECT payload FROM identities WHERE domain=?1 AND key=?2",params![domain,key],|r|r.get(0)).optional().map_err(err)?;
        bytes.map(|bytes| {
            if bytes.len()!=N*8 {return Err(err("invalid aggregate byte length"));}
            Ok(std::array::from_fn(|i|f64::from_bits(u64::from_le_bytes(bytes[i*8..(i+1)*8].try_into().unwrap()))))
        }).transpose()
    }
    pub fn set_f64_totals<const N:usize>(&self,domain:&str,key:&str,values:[f64;N])->Result<(),ResultValidationError> {
        Self::check(domain,key)?;if N>64 {return Err(err("aggregate byte budget exceeded"));}
        let bytes=values.into_iter().flat_map(|v|v.to_bits().to_le_bytes()).collect::<Vec<_>>();
        self.connection.execute("INSERT INTO identities(domain,key,value,payload) VALUES(?1,?2,0,?3) ON CONFLICT(domain,key) DO UPDATE SET payload=excluded.payload",params![domain,key,bytes]).map_err(err)?;Ok(())
    }
    /// A single canonical row per indexed key, with a pre-allocation byte cap.
    pub fn set_row(&self, domain: &str, key: &str, row: &super::row_sources::ResultRow)
        -> Result<(), ResultValidationError> {
        Self::check(domain, key)?;
        if crate::engine_service::serialized_json_size(row).map_err(err)? > 1024*1024 {
            return Err(err("indexed row byte budget exceeded"));
        }
        let bytes = serde_json::to_vec(row).map_err(err)?;
        self.connection.execute("INSERT INTO identities(domain,key,value,payload) VALUES(?1,?2,0,?3) ON CONFLICT(domain,key) DO UPDATE SET payload=excluded.payload",
            params![domain, key, bytes]).map_err(err)?;
        Ok(())
    }
    pub fn row(&self, domain: &str, key: &str)
        -> Result<Option<super::row_sources::ResultRow>, ResultValidationError> {
        Self::check(domain, key)?;
        let bytes: Option<Vec<u8>> = self.connection.prepare_cached(
            "SELECT payload FROM identities WHERE domain=?1 AND key=?2 AND length(payload)<=1048576")
            .map_err(err)?.query_row(params![domain, key], |row|row.get(0)).optional().map_err(err)?;
        bytes.map(|bytes|serde_json::from_slice(&bytes).map_err(err)).transpose()
    }
    pub fn all_one(&self,domain:&str)->Result<bool,ResultValidationError> {
        let bad:bool=self.connection.query_row("SELECT EXISTS(SELECT 1 FROM identities WHERE domain=?1 AND value!=1)",[domain],|row|row.get(0)).map_err(err)?;Ok(!bad)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_identity_sets_counts_integer_positions_and_cleanup() {
        let index=ValidationIdentityIndex::new().unwrap();let path=index._file.path().to_path_buf();
        for key in ["a|b","a\u{0}b","\u{754c}",""] {
            assert!(index.insert("a",key,9007199254740993usize).unwrap());
            assert!(!index.insert("a",key,0).unwrap());
            assert_eq!(index.position("a",key).unwrap(),Some(9007199254740993));
            index.insert("b",key,1).unwrap();
        }
        assert!(index.same_keys("a","b").unwrap());assert!(!index.same_counts("a","b").unwrap());
        assert!(index.all_one("b").unwrap());index.increment("b","a|b").unwrap();assert!(!index.all_one("b").unwrap());
        assert!(index.insert("x",&"x".repeat(65537),0).is_err());
        let values=[-0.0,f64::from_bits(0x7ff8000000000001)];
        index.set_f64_totals("sum","bits",values).unwrap();
        assert_eq!(index.f64_totals::<2>("sum","bits").unwrap().unwrap().map(f64::to_bits),values.map(f64::to_bits));
        assert!(index.f64_totals::<65>("sum","bits").is_err());
        drop(index);assert!(!path.exists());
    }
}
