//! Exact event-to-session lookup without duplicating sealed Arrow string columns.
use crate::arrow_table::StringColumn;
#[cfg(test)]
use crate::arrow_table::{ArrowColumn};
use serde::{Deserialize, Deserializer, Serialize, Serializer, ser::SerializeMap};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Debug, Clone)]
enum Storage {
    Owned(Arc<BTreeMap<String, String>>),
    Columns {
        times: StringColumn,
        labels: StringColumn,
        // Ordered sources need no per-row index; unordered sources preserve exact lookup.
        order: Option<Arc<Vec<usize>>>,
    },
}

#[derive(Debug, Clone)]
pub struct SessionLabelMap(Storage);

impl Default for SessionLabelMap {
    fn default() -> Self { Self(Storage::Owned(Arc::new(BTreeMap::new()))) }
}

impl SessionLabelMap {
    pub fn from_columns<'a, 'b>(
        times: impl IntoIterator<Item = Option<&'a str>>,
        labels: impl IntoIterator<Item = Option<&'b str>>,
    ) -> Result<Self, String> {
        use crate::arrow_table::ArrowColumn;
        let times = ArrowColumn::from_values("event_timestamp", times);
        let labels = ArrowColumn::from_values("session_label", labels);
        Self::from_runtime_columns(times.str()?, labels.str()?)
    }

    pub(crate) fn from_runtime_columns(times: &StringColumn, labels: &StringColumn) -> Result<Self, String> {
        if times.len() != labels.len() {
            return Err("event timestamps and session labels have different lengths".into());
        }
        if times.null_count() != 0 || labels.null_count() != 0 {
            return Err("session map columns contain null values".into());
        }
        let mut previous = None;
        let mut ordered = true;
        for time in times.iter().flatten() {
            if let Some(prior) = previous {
                if prior == time { return Err(Self::duplicate_error(time)); }
                if prior > time { ordered = false; }
            }
            previous = Some(time);
        }
        let order = if ordered { None } else {
            let mut indices: Vec<_> = (0..times.len()).collect();
            indices.sort_unstable_by(|a, b| times.get(*a).cmp(&times.get(*b)));
            for pair in indices.windows(2) {
                if times.get(pair[0]) == times.get(pair[1]) {
                    return Err(Self::duplicate_error(times.get(pair[0]).unwrap()));
                }
            }
            Some(Arc::new(indices))
        };
        Ok(Self(Storage::Columns { times: times.clone(), labels: labels.clone(), order }))
    }

    fn duplicate_error(time: &str) -> String {
        format!("duplicate event timestamp while building session map: {time}")
    }

    pub fn len(&self) -> usize {
        match &self.0 { Storage::Owned(map) => map.len(), Storage::Columns { times, .. } => times.len() }
    }

    pub fn is_empty(&self) -> bool { self.len() == 0 }

    pub fn get(&self, time: &str) -> Option<&str> {
        match &self.0 {
            Storage::Owned(map) => map.get(time).map(String::as_str),
            Storage::Columns { times, labels, order } => {
                let mut low = 0;
                let mut high = times.len();
                while low < high {
                    let mid = low + (high - low) / 2;
                    let index = order.as_ref().map_or(mid, |rows| rows[mid]);
                    match times.get(index)?.cmp(time) {
                        std::cmp::Ordering::Less => low = mid + 1,
                        std::cmp::Ordering::Greater => high = mid,
                        std::cmp::Ordering::Equal => return labels.get(index),
                    }
                }
                None
            }
        }
    }

    pub fn iter(&self) -> Box<dyn Iterator<Item = (&str, &str)> + '_> {
        match &self.0 {
            Storage::Owned(map) => Box::new(map.iter().map(|(k, v)| (k.as_str(), v.as_str()))),
            Storage::Columns { times, labels, order: None } =>
                Box::new(times.iter().flatten().zip(labels.iter().flatten())),
            Storage::Columns { times, labels, order: Some(rows) } =>
                Box::new(rows.iter().map(|row| (times.get(*row).unwrap(), labels.get(*row).unwrap()))),
        }
    }

    pub fn insert(&mut self, time: String, label: String) -> Option<String> {
        if matches!(self.0, Storage::Columns { .. }) {
            self.0 = Storage::Owned(Arc::new(self.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()));
        }
        match &mut self.0 {
            Storage::Owned(map) => Arc::make_mut(map).insert(time, label),
            Storage::Columns { .. } => unreachable!(),
        }
    }
}

impl From<BTreeMap<String, String>> for SessionLabelMap {
    fn from(map: BTreeMap<String, String>) -> Self { Self(Storage::Owned(Arc::new(map))) }
}

impl FromIterator<(String, String)> for SessionLabelMap {
    fn from_iter<T: IntoIterator<Item = (String, String)>>(iter: T) -> Self {
        BTreeMap::from_iter(iter).into()
    }
}

impl PartialEq for SessionLabelMap {
    fn eq(&self, other: &Self) -> bool { self.len() == other.len() && self.iter().eq(other.iter()) }
}
impl Eq for SessionLabelMap {}
impl PartialEq<BTreeMap<String, String>> for SessionLabelMap {
    fn eq(&self, other: &BTreeMap<String, String>) -> bool {
        self.len() == other.len() && self.iter().eq(other.iter().map(|(k,v)| (k.as_str(), v.as_str())))
    }
}

impl Serialize for SessionLabelMap {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.len()))?;
        for (key, value) in self.iter() { map.serialize_entry(key, value)?; }
        map.end()
    }
}
impl<'de> Deserialize<'de> for SessionLabelMap {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        BTreeMap::<String, String>::deserialize(deserializer).map(Self::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unordered_chunked_columns_preserve_lookup_json_and_clone_after_source_drop() {
        let mut times = ArrowColumn::from_values("time", ["b", "a"]);
        let mut labels = ArrowColumn::from_values("session", ["day2", "day1"]);
        times.append(&ArrowColumn::from_values("time", ["c"])).unwrap();
        labels.append(&ArrowColumn::from_values("session", ["day3"])).unwrap();
        let map = SessionLabelMap::from_runtime_columns(times.str().unwrap(), labels.str().unwrap()).unwrap();
        let clone = map.clone();
        drop(times); drop(labels); drop(map);
        assert_eq!(clone.get("a"), Some("day1"));
        assert_eq!(clone.get("b"), Some("day2"));
        assert_eq!(clone.get("c"), Some("day3"));
        assert_eq!(clone.get("bb"), None);
        let expected: BTreeMap<String, String> = BTreeMap::from([("a".into(), "day1".into()), ("b".into(), "day2".into()), ("c".into(), "day3".into())]);
        let json = serde_json::to_string(&clone).unwrap();
        assert_eq!(json, serde_json::to_string(&expected).unwrap());
        assert_eq!(serde_json::from_str::<SessionLabelMap>(&json).unwrap(), clone);
        let mut changed = clone.clone();
        assert_eq!(changed.insert("a".into(), "changed".into()), Some("day1".into()));
        assert_eq!(clone.get("a"), Some("day1"));
    }

    #[test]
    fn duplicates_missing_values_and_empty_columns_match_map_contract() {
        let labels = ArrowColumn::from_values("session", ["x", "y", "z"]);
        for keys in [["a", "a", "b"], ["a", "b", "a"]] {
            let times = ArrowColumn::from_values("time", keys);
            assert!(SessionLabelMap::from_runtime_columns(times.str().unwrap(), labels.str().unwrap())
                .unwrap_err().contains("duplicate event timestamp"));
        }
        let nulls = ArrowColumn::from_values("time", [Some("a"), None, Some("b")]);
        assert!(SessionLabelMap::from_runtime_columns(nulls.str().unwrap(), labels.str().unwrap()).is_err());
        let empty = ArrowColumn::from_values("empty", Vec::<String>::new());
        let map = SessionLabelMap::from_runtime_columns(empty.str().unwrap(), empty.str().unwrap()).unwrap();
        assert!(map.is_empty()); assert_eq!(map.get("a"), None);
        assert_eq!(serde_json::to_string(&map).unwrap(), "{}");
    }
}
