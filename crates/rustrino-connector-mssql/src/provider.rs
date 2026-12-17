use std::any::Any;
use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use datafusion::arrow::array::{
    ArrayRef, BooleanBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
    Int64Builder, StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::Session;
use datafusion::datasource::memory::MemTable;
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::TableType;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::Expr;
use tiberius::{Client, ColumnData, Config};
use tokio::net::TcpStream;
use tokio_util::compat::TokioAsyncWriteCompatExt;

#[derive(Debug)]
pub struct MssqlTableProvider {
    schema: SchemaRef,
    conn_config: Config,
    table_ref: String,
}

impl MssqlTableProvider {
    pub fn new(schema: SchemaRef, conn_config: Config, table_ref: String) -> Self {
        Self {
            schema,
            conn_config,
            table_ref,
        }
    }

    async fn fetch_all(&self) -> Result<Vec<RecordBatch>> {
        let tcp = TcpStream::connect(self.conn_config.get_addr()).await?;
        tcp.set_nodelay(true)?;
        let mut client = Client::connect(self.conn_config.clone(), tcp.compat_write()).await?;

        let query = format!("SELECT * FROM {}", self.table_ref);
        let rows = client
            .simple_query(query)
            .await?
            .into_first_result()
            .await?;

        if rows.is_empty() {
            return Ok(vec![RecordBatch::new_empty(self.schema.clone())]);
        }

        let nrows = rows.len();
        let mut columns: Vec<Box<dyn AppendValue>> = self
            .schema
            .fields()
            .iter()
            .map(|f| make_builder(f.data_type(), nrows))
            .collect();

        for row in &rows {
            let cells: Vec<&ColumnData<'_>> = row.cells().map(|(_, v)| v).collect();
            for (col_idx, builder) in columns.iter_mut().enumerate() {
                builder.append(cells.get(col_idx).copied());
            }
        }

        let arrays: Vec<ArrayRef> = columns.iter_mut().map(|b| b.finish()).collect();
        Ok(vec![RecordBatch::try_new(self.schema.clone(), arrays)?])
    }
}

// ─── Dynamic dispatch ─────────────────────────────────────────────────────────

trait AppendValue: Send {
    fn append(&mut self, val: Option<&ColumnData<'_>>);
    fn finish(&mut self) -> ArrayRef;
}

fn make_builder(dt: &DataType, cap: usize) -> Box<dyn AppendValue> {
    match dt {
        DataType::Int16 => Box::new(I16B(Int16Builder::with_capacity(cap))),
        DataType::Int32 => Box::new(I32B(Int32Builder::with_capacity(cap))),
        DataType::Int64 => Box::new(I64B(Int64Builder::with_capacity(cap))),
        DataType::Float32 => Box::new(F32B(Float32Builder::with_capacity(cap))),
        DataType::Float64 => Box::new(F64B(Float64Builder::with_capacity(cap))),
        DataType::Boolean => Box::new(BoolB(BooleanBuilder::with_capacity(cap))),
        _ => Box::new(StrB(StringBuilder::with_capacity(cap, cap * 16))),
    }
}

macro_rules! numeric_builder {
    ($name:ident, $inner:ty, $variant:ident, $rust_ty:ty) => {
        struct $name($inner);
        impl AppendValue for $name {
            fn append(&mut self, val: Option<&ColumnData<'_>>) {
                match val {
                    Some(ColumnData::$variant(Some(v))) => self.0.append_value(*v as $rust_ty),
                    _ => self.0.append_null(),
                }
            }
            fn finish(&mut self) -> ArrayRef {
                Arc::new(self.0.finish())
            }
        }
    };
}
numeric_builder!(I16B, Int16Builder, I16, i16);
numeric_builder!(I32B, Int32Builder, I32, i32);
numeric_builder!(I64B, Int64Builder, I64, i64);
numeric_builder!(F32B, Float32Builder, F32, f32);
numeric_builder!(F64B, Float64Builder, F64, f64);

struct BoolB(BooleanBuilder);
impl AppendValue for BoolB {
    fn append(&mut self, val: Option<&ColumnData<'_>>) {
        match val {
            Some(ColumnData::Bit(Some(v))) => self.0.append_value(*v),
            _ => self.0.append_null(),
        }
    }
    fn finish(&mut self) -> ArrayRef {
        Arc::new(self.0.finish())
    }
}

struct StrB(StringBuilder);
impl AppendValue for StrB {
    fn append(&mut self, val: Option<&ColumnData<'_>>) {
        let s: Option<String> = match val {
            Some(ColumnData::String(Some(v))) => Some(v.to_string()),
            Some(ColumnData::I16(Some(v))) => Some(v.to_string()),
            Some(ColumnData::I32(Some(v))) => Some(v.to_string()),
            Some(ColumnData::I64(Some(v))) => Some(v.to_string()),
            Some(ColumnData::F32(Some(v))) => Some(v.to_string()),
            Some(ColumnData::F64(Some(v))) => Some(v.to_string()),
            Some(ColumnData::Bit(Some(v))) => Some(v.to_string()),
            _ => None,
        };
        match s {
            Some(v) => self.0.append_value(&v),
            None => self.0.append_null(),
        }
    }
    fn finish(&mut self) -> ArrayRef {
        Arc::new(self.0.finish())
    }
}

// ─── TableProvider ────────────────────────────────────────────────────────────

#[async_trait]
impl datafusion::catalog::TableProvider for MssqlTableProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let batches = self
            .fetch_all()
            .await
            .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
        let mem = MemTable::try_new(self.schema.clone(), vec![batches])?;
        mem.scan(state, projection, filters, limit).await
    }
}

// ─── Schema discovery ─────────────────────────────────────────────────────────

pub async fn discover_tables(cfg: &Config) -> Result<Vec<(String, String, SchemaRef)>> {
    let tcp = TcpStream::connect(cfg.get_addr()).await?;
    tcp.set_nodelay(true)?;
    let mut client = Client::connect(cfg.clone(), tcp.compat_write()).await?;

    let rows = client
        .simple_query(
            "SELECT TABLE_SCHEMA, TABLE_NAME FROM INFORMATION_SCHEMA.TABLES \
             WHERE TABLE_TYPE='BASE TABLE' ORDER BY 1,2",
        )
        .await?
        .into_first_result()
        .await?;

    let mut result = Vec::new();
    for row in rows {
        let schema_name: &str = row.get(0).unwrap_or("dbo");
        let table_name: &str = row.get(1).unwrap_or("");
        if table_name.is_empty() {
            continue;
        }

        let col_rows = client
            .simple_query(format!(
                "SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS \
                 WHERE TABLE_SCHEMA='{}' AND TABLE_NAME='{}' ORDER BY ORDINAL_POSITION",
                schema_name, table_name
            ))
            .await?
            .into_first_result()
            .await?;

        let fields: Vec<Field> = col_rows
            .iter()
            .filter_map(|r| {
                let col: &str = r.get(0)?;
                let dtype: &str = r.get(1).unwrap_or("varchar");
                Some(Field::new(col, mssql_type_to_arrow(dtype), true))
            })
            .collect();

        result.push((
            schema_name.to_string(),
            table_name.to_string(),
            Arc::new(Schema::new(fields)),
        ));
    }
    Ok(result)
}

fn mssql_type_to_arrow(t: &str) -> DataType {
    match t.to_lowercase().as_str() {
        "smallint" => DataType::Int16,
        "int" => DataType::Int32,
        "bigint" => DataType::Int64,
        "real" => DataType::Float32,
        "float" => DataType::Float64,
        "bit" => DataType::Boolean,
        _ => DataType::Utf8,
    }
}
