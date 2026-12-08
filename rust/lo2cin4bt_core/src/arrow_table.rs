use arrow_array::{cast::AsArray, iterator::ArrayIter, types::*, *};
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef, TimeUnit};
use std::{marker::PhantomData, sync::Arc};

/// Immutable Arrow buffers, with independent chunk boundaries for projected columns.
#[derive(Clone, Debug)]
struct Buffers {
    arrays: Arc<[ArrayRef]>,
    ends: Arc<[usize]>,
}

impl Buffers {
    fn new(arrays: Vec<ArrayRef>) -> Self {
        let mut length = 0;
        let ends = arrays
            .iter()
            .map(|array| {
                length += array.len();
                length
            })
            .collect();
        Self {
            arrays: arrays.into(),
            ends,
        }
    }

    fn len(&self) -> usize {
        self.ends.last().copied().unwrap_or(0)
    }

    fn locate(&self, index: usize) -> (usize, usize) {
        let chunk = self.ends.partition_point(|&end| end <= index);
        let start = chunk.checked_sub(1).map_or(0, |prior| self.ends[prior]);
        (chunk, index - start)
    }
}

pub(crate) trait ReadCell {
    type Value<'a>;

    fn value(array: &dyn Array, index: usize) -> Self::Value<'_>;
}

impl<T: ArrowPrimitiveType> ReadCell for PrimitiveArray<T> {
    type Value<'a> = T::Native;

    fn value(array: &dyn Array, index: usize) -> T::Native {
        array.as_primitive::<T>().value(index)
    }
}

impl ReadCell for BooleanArray {
    type Value<'a> = bool;

    fn value(array: &dyn Array, index: usize) -> bool {
        array.as_boolean().value(index)
    }
}

#[derive(Debug)]
pub(crate) struct StringCell;
impl ReadCell for StringCell {
    type Value<'a> = &'a str;

    fn value(array: &dyn Array, index: usize) -> &str {
        match array.data_type() {
            DataType::Utf8 => array.as_string::<i32>().value(index),
            DataType::LargeUtf8 => array.as_string::<i64>().value(index),
            DataType::Utf8View => array.as_string_view().value(index),
            _ => unreachable!("validated string column"),
        }
    }
}

#[derive(Debug)]
pub(crate) struct ArrowChunks<A> {
    buffers: Buffers,
    kind: PhantomData<A>,
}

impl<A> Clone for ArrowChunks<A> {
    fn clone(&self) -> Self {
        Self::new(self.buffers.clone())
    }
}

impl<A> ArrowChunks<A> {
    fn new(buffers: Buffers) -> Self {
        Self {
            buffers,
            kind: PhantomData,
        }
    }
}

impl<A: ReadCell> ArrowChunks<A> {
    pub(crate) fn len(&self) -> usize {
        self.buffers.len()
    }

    pub(crate) fn null_count(&self) -> usize {
        self.buffers
            .arrays
            .iter()
            .map(|array| array.null_count())
            .sum()
    }

    pub(crate) fn get(&self, index: usize) -> Option<A::Value<'_>> {
        let (chunk, offset) = self.buffers.locate(index);
        let array = self.buffers.arrays.get(chunk)?;
        array
            .is_valid(offset)
            .then(|| A::value(array.as_ref(), offset))
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = Option<A::Value<'_>>> {
        self.buffers.arrays.iter().flat_map(|array| {
            (0..array.len()).map(|index| {
                array
                    .is_valid(index)
                    .then(|| A::value(array.as_ref(), index))
            })
        })
    }
}

impl<T: ArrowPrimitiveType> ArrowChunks<PrimitiveArray<T>> {
    pub(crate) fn downcast_iter(&self) -> impl Iterator<Item = &PrimitiveArray<T>> {
        self.buffers
            .arrays
            .iter()
            .map(|array| array.as_primitive::<T>())
    }

    #[cfg(test)]
    pub(crate) fn chunks(&self) -> &[ArrayRef] {
        &self.buffers.arrays
    }
}

#[cfg(test)]
impl ArrowChunks<BooleanArray> {
    pub(crate) fn downcast_iter(&self) -> impl Iterator<Item = &BooleanArray> {
        self.buffers.arrays.iter().map(|array| array.as_boolean())
    }
}

pub(crate) type StringColumn = ArrowChunks<StringCell>;
pub(crate) type FloatColumn = ArrowChunks<Float64Array>;
pub(crate) type IntColumn = ArrowChunks<Int64Array>;

#[derive(Clone, Debug)]
enum TypedBuffers {
    String(StringColumn),
    Float(FloatColumn),
    Int(IntColumn),
    UInt(ArrowChunks<UInt64Array>),
    Bool(ArrowChunks<BooleanArray>),
    Other,
}

#[derive(Clone, Debug)]
pub(crate) struct ArrowColumn {
    field: FieldRef,
    buffers: Buffers,
    typed: TypedBuffers,
}

macro_rules! access {
    ($method:ident, $variant:ident, $ty:ty) => {
        pub(crate) fn $method(&self) -> Result<&$ty, String> {
            match &self.typed {
                TypedBuffers::$variant(values) => Ok(values),
                _ => Err(format!(
                    "{} has unexpected type {}",
                    self.field.name(),
                    self.dtype()
                )),
            }
        }
    };
}

impl ArrowColumn {
    fn from_arrays(field: FieldRef, arrays: Vec<ArrayRef>) -> Self {
        let buffers = Buffers::new(arrays);
        let typed = match field.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                TypedBuffers::String(ArrowChunks::new(buffers.clone()))
            }
            DataType::Float64 => TypedBuffers::Float(ArrowChunks::new(buffers.clone())),
            DataType::Int64 => TypedBuffers::Int(ArrowChunks::new(buffers.clone())),
            DataType::UInt64 => TypedBuffers::UInt(ArrowChunks::new(buffers.clone())),
            DataType::Boolean => TypedBuffers::Bool(ArrowChunks::new(buffers.clone())),
            _ => TypedBuffers::Other,
        };
        Self {
            field,
            buffers,
            typed,
        }
    }

    pub(crate) fn from_array(name: &str, array: ArrayRef) -> Self {
        let field = Arc::new(Field::new(name, array.data_type().clone(), true));
        Self::from_arrays(field, vec![array])
    }

    pub(crate) fn from_values<I: IntoIterator>(name: &str, values: I) -> Self
    where
        I::Item: BuildArray,
    {
        Self::from_array(name, I::Item::build(values.into_iter()))
    }

    /// Match the metrics handoff schema, including nullable Arrow string views.
    pub(crate) fn metrics_output_column(&self) -> Self {
        let dtype = if self.str().is_ok() {
            DataType::Utf8View
        } else {
            self.dtype().clone()
        };
        let arrays = self
            .buffers
            .arrays
            .iter()
            .map(|array| match array.data_type() {
                DataType::Utf8 => {
                    Arc::new(StringViewArray::from(array.as_string::<i32>())) as ArrayRef
                }
                DataType::LargeUtf8 => {
                    Arc::new(StringViewArray::from(array.as_string::<i64>())) as ArrayRef
                }
                _ => array.clone(),
            })
            .collect();
        let field = Arc::new(Field::new(self.field.name(), dtype, true));
        Self::from_arrays(field, arrays)
    }

    pub(crate) fn null_flags(&self) -> impl Iterator<Item = bool> + '_ {
        self.buffers
            .arrays
            .iter()
            .flat_map(|array| (0..array.len()).map(|index| array.is_null(index)))
    }

    #[cfg(test)]
    pub(crate) fn with_name(mut self, name: &str) -> Self {
        self.rename(name);
        self
    }

    #[cfg(test)]
    pub(crate) fn name(&self) -> &str {
        self.field.name()
    }

    #[cfg(test)]
    pub(crate) fn value_text(&self, index: usize) -> String {
        let (chunk, row) = self.buffers.locate(index);
        let array = &self.buffers.arrays[chunk];
        if array.is_null(row) {
            return "null".into();
        }
        match self.dtype() {
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => {
                format!("{:?}", StringCell::value(array.as_ref(), row))
            }
            DataType::Float64 => format!("{:?}", array.as_primitive::<Float64Type>().value(row)),
            DataType::Int64 => array.as_primitive::<Int64Type>().value(row).to_string(),
            DataType::UInt64 => array.as_primitive::<UInt64Type>().value(row).to_string(),
            DataType::Boolean => array.as_boolean().value(row).to_string(),
            other => panic!("unexpected snapshot type {other}"),
        }
    }

    pub(crate) fn dtype(&self) -> &DataType {
        self.field.data_type()
    }

    pub(crate) fn len(&self) -> usize {
        self.buffers.len()
    }

    pub(crate) fn rename(&mut self, name: &str) {
        self.field = Arc::new(self.field.as_ref().clone().with_name(name));
    }

    access!(str, String, StringColumn);
    access!(f64, Float, FloatColumn);
    access!(i64, Int, IntColumn);
    access!(u64, UInt, ArrowChunks<UInt64Array>);
    access!(bool, Bool, ArrowChunks<BooleanArray>);

    pub(crate) fn slice(&self, offset: usize, len: usize) -> Self {
        let mut remaining = len.min(self.len().saturating_sub(offset));
        let (chunk, mut start) = self.buffers.locate(offset);
        let mut arrays = Vec::new();
        for array in &self.buffers.arrays[chunk..] {
            if remaining == 0 {
                break;
            }
            let length = remaining.min(array.len() - start);
            arrays.push(if start == 0 && length == array.len() {
                array.clone()
            } else {
                array.slice(start, length)
            });
            remaining -= length;
            start = 0;
        }
        Self::from_arrays(self.field.clone(), arrays)
    }

    pub(crate) fn cast(&self, dtype: &DataType) -> Result<Self, String> {
        if dtype == self.dtype() || (*dtype == DataType::Utf8 && self.str().is_ok()) {
            return Ok(self.clone());
        }
        let arrays = self
            .buffers
            .arrays
            .iter()
            .map(|array| cast_array(array, dtype))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self::from_arrays(
            Arc::new(self.field.as_ref().clone().with_data_type(dtype.clone())),
            arrays,
        ))
    }

    #[cfg(test)]
    pub(crate) fn chunks(&self) -> &[ArrayRef] {
        &self.buffers.arrays
    }

    #[cfg(test)]
    pub(crate) fn append(&mut self, other: &Self) -> Result<(), String> {
        if self.dtype() != other.dtype() {
            return Err("cannot append columns with different types".into());
        }
        let arrays = self
            .buffers
            .arrays
            .iter()
            .chain(other.buffers.arrays.iter())
            .cloned()
            .collect();
        *self = Self::from_arrays(self.field.clone(), arrays);
        Ok(())
    }
}

fn cast_array(array: &ArrayRef, target: &DataType) -> Result<ArrayRef, String> {
    let source = array.data_type();
    macro_rules! primitive_map {
        ($ty:ty, $iter:expr) => {{
            let values = array.as_primitive::<$ty>();
            $iter(values.iter())
        }};
    }
    macro_rules! numeric {
        ($fun:expr, $float:expr) => {
            match source {
                DataType::Int8 => primitive_map!(Int8Type, $fun),
                DataType::Int16 => primitive_map!(Int16Type, $fun),
                DataType::Int32 => primitive_map!(Int32Type, $fun),
                DataType::Int64 => primitive_map!(Int64Type, $fun),
                DataType::UInt8 => primitive_map!(UInt8Type, $fun),
                DataType::UInt16 => primitive_map!(UInt16Type, $fun),
                DataType::UInt32 => primitive_map!(UInt32Type, $fun),
                DataType::UInt64 => primitive_map!(UInt64Type, $fun),
                DataType::Float32 => primitive_map!(Float32Type, $fun),
                DataType::Float64 => primitive_map!(Float64Type, $float),
                _ => return Err(format!("unsupported conversion from {source} to {target}")),
            }
        };
    }
    macro_rules! string_map {
        ($map:expr) => {
            (0..array.len()).map(|index| {
                array
                    .is_valid(index)
                    .then(|| StringCell::value(array.as_ref(), index))
                    .and_then($map)
            })
        };
    }
    fn display<T: ToString>(values: impl Iterator<Item = Option<T>>) -> ArrayRef {
        Arc::new(StringArray::from_iter(
            values.map(|value| value.map(|value| value.to_string())),
        ))
    }
    let is_string = matches!(
        source,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    );
    let result: ArrayRef = match (source, target) {
        (DataType::Null, _) => new_null_array(target, array.len()),
        (_, DataType::Float64) if is_string => {
            Arc::new(Float64Array::from_iter(string_map!(|text| text
                .parse()
                .ok())))
        }
        (DataType::Boolean, DataType::Float64) => Arc::new(Float64Array::from_iter(
            array
                .as_boolean()
                .iter()
                .map(|v| v.map(|v| u8::from(v) as f64)),
        )),
        (_, DataType::Float64) => numeric!(
            |iter: ArrayIter<&PrimitiveArray<_>>| Arc::new(Float64Array::from_iter(
                iter.map(|v| v.map(|v| v as f64))
            )),
            |iter: ArrayIter<&Float64Array>| Arc::new(Float64Array::from_iter(iter))
        ),
        (_, DataType::UInt64) if is_string => {
            Arc::new(UInt64Array::from_iter(string_map!(|text| text
                .parse()
                .ok())))
        }
        (DataType::Float32, DataType::UInt64) => {
            primitive_map!(Float32Type, |iter: ArrayIter<&Float32Array>| Arc::new(
                UInt64Array::from_iter(iter.map(|v| v.and_then(|v| float_to_u64(v as f64))))
            ))
        }
        (DataType::Float64, DataType::UInt64) => {
            primitive_map!(Float64Type, |iter: ArrayIter<&Float64Array>| Arc::new(
                UInt64Array::from_iter(iter.map(|v| v.and_then(float_to_u64)))
            ))
        }
        (DataType::Boolean, DataType::UInt64) => Arc::new(UInt64Array::from_iter(
            array.as_boolean().iter().map(|v| v.map(u64::from)),
        )),
        (_, DataType::UInt64) => {
            macro_rules! integer {
                ($ty:ty) => {
                    Arc::new(UInt64Array::from_iter(
                        array
                            .as_primitive::<$ty>()
                            .iter()
                            .map(|v| v.and_then(|v| u64::try_from(v).ok())),
                    ))
                };
            }
            match source {
                DataType::Int8 => integer!(Int8Type),
                DataType::Int16 => integer!(Int16Type),
                DataType::Int32 => integer!(Int32Type),
                DataType::Int64 => integer!(Int64Type),
                DataType::UInt8 => Arc::new(UInt64Array::from_iter(
                    array
                        .as_primitive::<UInt8Type>()
                        .iter()
                        .map(|v| v.map(u64::from)),
                )),
                DataType::UInt16 => Arc::new(UInt64Array::from_iter(
                    array
                        .as_primitive::<UInt16Type>()
                        .iter()
                        .map(|v| v.map(u64::from)),
                )),
                DataType::UInt32 => Arc::new(UInt64Array::from_iter(
                    array
                        .as_primitive::<UInt32Type>()
                        .iter()
                        .map(|v| v.map(u64::from)),
                )),
                _ => return Err(format!("unsupported conversion from {source} to {target}")),
            }
        }
        (DataType::Timestamp(unit, _), DataType::Int64) => {
            macro_rules! physical {
                ($ty:ty) => {{
                    let values = array.as_primitive::<$ty>();
                    Arc::new(Int64Array::new(
                        values.values().clone(),
                        values.nulls().cloned(),
                    ))
                }};
            }
            match unit {
                TimeUnit::Second => physical!(TimestampSecondType),
                TimeUnit::Millisecond => physical!(TimestampMillisecondType),
                TimeUnit::Microsecond => physical!(TimestampMicrosecondType),
                TimeUnit::Nanosecond => physical!(TimestampNanosecondType),
            }
        }
        #[cfg(test)]
        (DataType::Int64, DataType::Timestamp(unit, zone)) => {
            let values = array.as_primitive::<Int64Type>();
            macro_rules! timestamp {
                ($ty:ty) => {
                    Arc::new(
                        PrimitiveArray::<$ty>::new(
                            values.values().clone(),
                            values.nulls().cloned(),
                        )
                        .with_timezone_opt(zone.clone()),
                    )
                };
            }
            match unit {
                TimeUnit::Second => timestamp!(TimestampSecondType),
                TimeUnit::Millisecond => timestamp!(TimestampMillisecondType),
                TimeUnit::Microsecond => timestamp!(TimestampMicrosecondType),
                TimeUnit::Nanosecond => timestamp!(TimestampNanosecondType),
            }
        }
        (DataType::Boolean, DataType::Utf8) => Arc::new(StringArray::from_iter(
            array
                .as_boolean()
                .iter()
                .map(|v| v.map(|v| if v { "true" } else { "false" })),
        )),
        (DataType::Date32, DataType::Utf8) => {
            display(array.as_primitive::<Date32Type>().iter().map(|value| {
                value
                    .and_then(arrow_array::temporal_conversions::date32_to_datetime)
                    .map(|date| date.date())
            }))
        }
        (DataType::Date64, DataType::Utf8) => {
            display(array.as_primitive::<Date64Type>().iter().map(|value| {
                value
                    .and_then(arrow_array::temporal_conversions::date64_to_datetime)
                    .map(|date| date.date())
            }))
        }
        (_, DataType::Utf8) => numeric!(display, display),
        _ => return Err(format!("unsupported conversion from {source} to {target}")),
    };
    Ok(result)
}

fn float_to_u64(value: f64) -> Option<u64> {
    (0.0..18_446_744_073_709_551_616.0)
        .contains(&value)
        .then_some(value as u64)
}

pub(crate) trait BuildArray {
    fn build(values: impl Iterator<Item = Self>) -> ArrayRef
    where
        Self: Sized;
}

macro_rules! builders {
    ($($ty:ty => $array:ty),+ $(,)?) => {$(
        impl BuildArray for $ty {
            fn build(values: impl Iterator<Item = Self>) -> ArrayRef {
                Arc::new(<$array>::from_iter(values.map(Some)))
            }
        }
        impl BuildArray for Option<$ty> {
            fn build(values: impl Iterator<Item = Self>) -> ArrayRef {
                Arc::new(<$array>::from_iter(values))
            }
        }
    )+};
}

builders! {
    f64 => Float64Array, i64 => Int64Array, u64 => UInt64Array,
    i32 => Int32Array, u32 => UInt32Array, bool => BooleanArray,
    String => StringArray, &str => StringArray,
    &String => StringArray, &&str => StringArray,
}

macro_rules! borrowed_values {
    ($($ty:ty),+ $(,)?) => {$(
        impl BuildArray for &$ty {
            fn build(values: impl Iterator<Item = Self>) -> ArrayRef {
                <$ty>::build(values.copied())
            }
        }
    )+};
}
borrowed_values!(f64, i64, u64, i32, u32, bool);

impl<T: BuildArray + Copy> BuildArray for &Option<T>
where
    Option<T>: BuildArray,
{
    fn build(values: impl Iterator<Item = Self>) -> ArrayRef {
        Option::<T>::build(values.copied())
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ArrowTable {
    rows: usize,
    schema: SchemaRef,
    columns: Vec<ArrowColumn>,
}

impl ArrowTable {
    pub(crate) fn new(rows: usize, columns: Vec<ArrowColumn>) -> Result<Self, String> {
        let mut names = std::collections::HashSet::new();
        for column in &columns {
            if column.len() != rows || !names.insert(column.field.name()) {
                return Err(format!(
                    "invalid length or duplicate column {}",
                    column.field.name()
                ));
            }
        }
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|column| column.field.clone())
                .collect::<Vec<_>>(),
        ));
        Ok(Self {
            rows,
            schema,
            columns,
        })
    }

    pub(crate) fn from_batch(batch: &RecordBatch) -> Self {
        let schema = batch.schema();
        let columns = schema
            .fields()
            .iter()
            .zip(batch.columns())
            .map(|(field, array)| ArrowColumn::from_arrays(field.clone(), vec![array.clone()]))
            .collect();
        Self {
            rows: batch.num_rows(),
            schema,
            columns,
        }
    }

    pub(crate) fn from_batches(
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
    ) -> Result<Self, String> {
        if batches
            .iter()
            .any(|batch| batch.schema_ref().fields() != schema.fields())
        {
            return Err("Arrow batch schema does not match the table schema".into());
        }
        let rows = batches.iter().map(RecordBatch::num_rows).sum();
        let columns = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                let arrays = batches
                    .iter()
                    .map(|batch| batch.column(index).clone())
                    .collect();
                ArrowColumn::from_arrays(field.clone(), arrays)
            })
            .collect();
        Ok(Self {
            rows,
            schema,
            columns,
        })
    }

    pub(crate) fn height(&self) -> usize {
        self.rows
    }
    pub(crate) fn width(&self) -> usize {
        self.columns.len()
    }
    pub(crate) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub(crate) fn column(&self, name: &str) -> Result<&ArrowColumn, String> {
        self.columns
            .iter()
            .find(|column| column.field.name() == name)
            .ok_or_else(|| format!("column {name} is missing"))
    }

    pub(crate) fn columns(&self) -> &[ArrowColumn] {
        &self.columns
    }

    pub(crate) fn get_column_names(&self) -> impl Iterator<Item = &String> {
        self.schema.fields().iter().map(|field| field.name())
    }

    pub(crate) fn with_column(&mut self, column: ArrowColumn) -> Result<&mut Self, String> {
        if column.len() != self.rows {
            return Err(format!("invalid length for column {}", column.field.name()));
        }
        if let Some(index) = self
            .columns
            .iter()
            .position(|old| old.field.name() == column.field.name())
        {
            self.columns[index] = column;
        } else {
            self.columns.push(column);
        }
        self.schema = Arc::new(Schema::new_with_metadata(
            self.columns
                .iter()
                .map(|column| column.field.clone())
                .collect::<Vec<_>>(),
            self.schema.metadata().clone(),
        ));
        Ok(self)
    }

    #[cfg(test)]
    pub(crate) fn drop_in_place(&mut self, name: &str) -> Result<ArrowColumn, String> {
        let index = self
            .schema
            .index_of(name)
            .map_err(|error| error.to_string())?;
        let column = self.columns.remove(index);
        self.schema = Arc::new(Schema::new_with_metadata(
            self.columns
                .iter()
                .map(|column| column.field.clone())
                .collect::<Vec<_>>(),
            self.schema.metadata().clone(),
        ));
        Ok(column)
    }

    #[cfg(test)]
    pub(crate) fn replace(
        &mut self,
        name: &str,
        mut column: ArrowColumn,
    ) -> Result<&mut Self, String> {
        self.column(name)?;
        column.rename(name);
        self.with_column(column)
    }

    pub(crate) fn estimated_size(&self) -> usize {
        self.columns
            .iter()
            .flat_map(|column| column.buffers.arrays.iter())
            .map(|array| {
                // IPC arrays can share one allocation for the whole batch. A
                // per-column budget counts the occupied slice of each buffer.
                array
                    .to_data()
                    .get_slice_memory_size()
                    .unwrap_or_else(|_| array.get_buffer_memory_size())
            })
            .sum()
    }

    pub(crate) fn stack(tables: Vec<Self>) -> Result<Self, String> {
        let first = tables.first().ok_or("cannot stack an empty table list")?;
        if tables.len() == 1 {
            return Ok(tables.into_iter().next().unwrap());
        }
        if tables.iter().any(|table| table.schema != first.schema) {
            return Err("cannot stack differing schemas".into());
        }
        let columns = first
            .columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                let arrays = tables
                    .iter()
                    .flat_map(|table| table.columns[index].buffers.arrays.iter())
                    .cloned()
                    .collect();
                ArrowColumn::from_arrays(column.field.clone(), arrays)
            })
            .collect();
        Ok(Self {
            rows: tables.iter().map(|table| table.rows).sum(),
            schema: first.schema.clone(),
            columns,
        })
    }

    #[cfg(test)]
    pub(crate) fn vstack_mut(&mut self, other: &Self) -> Result<&mut Self, String> {
        *self = Self::stack(vec![self.clone(), other.clone()])?;
        Ok(self)
    }

    #[cfg(test)]
    pub(crate) fn vstack(&self, other: &Self) -> Result<Self, String> {
        let mut stacked = self.clone();
        stacked.vstack_mut(other)?;
        Ok(stacked)
    }

    pub(crate) fn slice(&self, offset: usize, len: usize) -> Self {
        let rows = len.min(self.rows.saturating_sub(offset));
        let columns = self
            .columns
            .iter()
            .map(|column| column.slice(offset, rows))
            .collect();
        Self {
            rows,
            schema: self.schema.clone(),
            columns,
        }
    }

    pub(crate) fn batches(&self) -> impl Iterator<Item = Result<RecordBatch, String>> + '_ {
        let mut offset = 0;
        std::iter::from_fn(move || {
            if offset == self.rows {
                return None;
            }
            let arrays: Vec<_> = self
                .columns
                .iter()
                .map(|column| {
                    let (chunk, start) = column.buffers.locate(offset);
                    (&column.buffers.arrays[chunk], start)
                })
                .collect();
            let len = arrays
                .iter()
                .map(|(array, start)| array.len() - start)
                .min()
                .unwrap_or(self.rows - offset);
            offset += len;
            let arrays = arrays
                .into_iter()
                .map(|(array, start)| array.slice(start, len))
                .collect();
            Some(
                RecordBatch::try_new_with_options(
                    self.schema.clone(),
                    arrays,
                    &RecordBatchOptions::new().with_row_count(Some(len)),
                )
                .map_err(|error| error.to_string()),
            )
        })
    }

    pub(crate) fn filter(&self, mask: &BooleanArray) -> Result<Self, String> {
        if mask.len() != self.rows {
            return Err("filter length does not match row count".into());
        }
        let mut offset = 0;
        let batches = self
            .batches()
            .map(|batch| {
                let batch = batch?;
                let selection = mask.slice(offset, batch.num_rows());
                offset += batch.num_rows();
                arrow_select::filter::filter_record_batch(&batch, &selection)
                    .map_err(|error| error.to_string())
            })
            .collect::<Result<Vec<_>, _>>()?;
        Self::from_batches(self.schema.clone(), batches)
    }

    #[cfg(test)]
    pub(crate) fn equals_missing(&self, other: &Self) -> bool {
        if self.rows != other.rows || self.width() != other.width() {
            return false;
        }
        self.columns.iter().zip(&other.columns).all(|(a, b)| {
            if a.field.name() != b.field.name() {
                return false;
            }
            if let (Ok(a), Ok(b)) = (a.str(), b.str()) {
                return a.iter().eq(b.iter());
            }
            if a.dtype() != b.dtype() {
                return false;
            }
            if let (Ok(a), Ok(b)) = (a.f64(), b.f64()) {
                return a.iter().zip(b.iter()).all(|(a, b)| match (a, b) {
                    (Some(a), Some(b)) => a.to_bits() == b.to_bits(),
                    _ => a == b,
                });
            }
            let arrays = |column: &ArrowColumn| {
                let chunks: Vec<&dyn Array> =
                    column.buffers.arrays.iter().map(AsRef::as_ref).collect();
                arrow_select::concat::concat(&chunks)
            };
            self.rows == 0
                || matches!((arrays(a), arrays(b)), (Ok(a), Ok(b)) if a.as_ref() == b.as_ref())
        })
    }
}

pub(crate) fn read_parquet(file: std::fs::File) -> Result<ArrowTable, String> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(file).map_err(|error| error.to_string())?;
    let schema = builder.schema().clone();
    let batches = builder
        .build()
        .map_err(|error| error.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?;
    ArrowTable::from_batches(schema, batches)
}

#[cfg(test)]
pub(crate) fn write_parquet(file: std::fs::File, table: &ArrowTable) -> Result<(), String> {
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, table.schema().clone(), None)
        .map_err(|error| error.to_string())?;
    for batch in table.batches() {
        writer.write(&batch?).map_err(|error| error.to_string())?;
    }
    writer.close().map_err(|error| error.to_string())?;
    Ok(())
}

#[cfg(test)]
macro_rules! df {
    ($($name:expr => $values:expr),+ $(,)?) => {{
        let columns = vec![$($crate::arrow_table::ArrowColumn::from_values($name, $values)),+];
        $crate::arrow_table::ArrowTable::new(columns[0].len(), columns)
    }};
}
#[cfg(test)]
pub(crate) use df;
