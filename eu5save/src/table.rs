//! Minimal column builders -> Arrow RecordBatch -> Parquet (zstd).

use std::path::Path;
use std::sync::Arc;

use anyhow::Result;
use arrow_array::builder::{ListBuilder, StringBuilder};
use arrow_array::{Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};

pub enum Column {
    Int(Vec<Option<i64>>),
    Float(Vec<Option<f64>>),
    Str(Vec<Option<String>>),
    Bool(Vec<Option<bool>>),
    StrList(Vec<Vec<String>>),
}

impl Column {
    fn len(&self) -> usize {
        match self {
            Column::Int(v) => v.len(),
            Column::Float(v) => v.len(),
            Column::Str(v) => v.len(),
            Column::Bool(v) => v.len(),
            Column::StrList(v) => v.len(),
        }
    }

    fn into_array(self) -> (DataType, ArrayRef) {
        match self {
            Column::Int(v) => (DataType::Int64, Arc::new(Int64Array::from(v))),
            Column::Float(v) => (DataType::Float64, Arc::new(Float64Array::from(v))),
            Column::Str(v) => (DataType::Utf8, Arc::new(StringArray::from(v))),
            Column::Bool(v) => (DataType::Boolean, Arc::new(BooleanArray::from(v))),
            Column::StrList(v) => {
                let mut builder = ListBuilder::new(StringBuilder::new());
                for values in v {
                    for value in values {
                        builder.values().append_value(value);
                    }
                    builder.append(true);
                }
                let array = builder.finish();
                (array.data_type().clone(), Arc::new(array))
            }
        }
    }
}

/// An ordered set of named columns of equal length.
#[derive(Default)]
pub struct Table {
    pub columns: Vec<(String, Column)>,
}

impl Table {
    pub fn new() -> Table {
        Table { columns: Vec::new() }
    }

    pub fn push(&mut self, name: &str, column: Column) {
        self.columns.push((name.to_string(), column));
    }

    pub fn rows(&self) -> usize {
        self.columns.first().map(|(_, c)| c.len()).unwrap_or(0)
    }

    pub fn column(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|(n, _)| n == name).map(|(_, c)| c)
    }

    pub fn ints(&self, name: &str) -> &[Option<i64>] {
        match self.column(name) {
            Some(Column::Int(v)) => v,
            _ => panic!("no int column {name}"),
        }
    }

    pub fn floats(&self, name: &str) -> &[Option<f64>] {
        match self.column(name) {
            Some(Column::Float(v)) => v,
            _ => panic!("no float column {name}"),
        }
    }

    /// A float column, or `None` when the table has no such column (dynamic market-good buckets).
    pub fn floats_opt(&self, name: &str) -> Option<&[Option<f64>]> {
        match self.column(name) {
            Some(Column::Float(v)) => Some(v),
            _ => None,
        }
    }

    pub fn strs(&self, name: &str) -> &[Option<String>] {
        match self.column(name) {
            Some(Column::Str(v)) => v,
            _ => panic!("no string column {name}"),
        }
    }

    pub fn str_lists(&self, name: &str) -> &[Vec<String>] {
        match self.column(name) {
            Some(Column::StrList(v)) => v,
            _ => panic!("no list column {name}"),
        }
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.columns.iter().map(|(n, _)| n.as_str())
    }

    /// Insert a column before `before` (or append when that column does not exist).
    pub fn insert_before(&mut self, before: &str, name: &str, column: Column) {
        let at = self.columns.iter().position(|(n, _)| n == before).unwrap_or(self.columns.len());
        self.columns.insert(at, (name.to_string(), column));
    }

    pub fn remove(&mut self, name: &str) -> Option<Column> {
        let at = self.columns.iter().position(|(n, _)| n == name)?;
        Some(self.columns.remove(at).1)
    }

    pub fn write_parquet(self, path: &Path) -> Result<usize> {
        let rows = self.rows();
        let mut fields = Vec::with_capacity(self.columns.len());
        let mut arrays = Vec::with_capacity(self.columns.len());
        for (name, column) in self.columns {
            let (data_type, array) = column.into_array();
            fields.push(Field::new(name, data_type, true));
            arrays.push(array);
        }
        let schema = Arc::new(Schema::new(fields));
        let batch = if arrays.is_empty() {
            RecordBatch::new_empty(schema.clone())
        } else {
            RecordBatch::try_new(schema.clone(), arrays)?
        };
        // No column statistics: the files are small and read whole, and parquet-rs writes float statistics
        // fields (NaN counts) that older Polars readers reject.
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(1)?))
            .set_statistics_enabled(EnabledStatistics::None)
            .build();
        // Encode in memory and write once: the Windows build writes into WSL over a file bridge where
        // every small write is a round trip.
        let mut buffer = Vec::with_capacity(1 << 20);
        let mut writer = ArrowWriter::try_new(&mut buffer, schema, Some(props))?;
        writer.write(&batch)?;
        writer.close()?;
        std::fs::write(path, &buffer)?;
        Ok(rows)
    }
}
