use std::convert;
use std::io::Read;
use std::sync::Arc;

use crate::sql::arrow_sql_gen::arrow::map_data_type_to_array_builder_optional;
use crate::sql::arrow_sql_gen::statement::map_data_type_to_column_type;
use arrow::array::{
    new_null_array, Array, ArrayBuilder, ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder,
    Decimal128Builder, FixedSizeListBuilder, Float32Builder, Float64Builder, Int16Builder,
    Int32Builder, Int64Builder, Int8Builder, IntervalMonthDayNanoBuilder, LargeBinaryBuilder,
    LargeStringBuilder, ListBuilder, RecordBatch, RecordBatchOptions, StringArray, StringBuilder,
    StringDictionaryBuilder, StructBuilder, Time64NanosecondBuilder, TimestampNanosecondBuilder,
    UInt32Builder,
};
use arrow::datatypes::{
    DataType, Date32Type, Field, Int8Type, IntervalMonthDayNanoType, IntervalUnit, Schema,
    SchemaRef, TimeUnit,
};
use arrow_json::ReaderBuilder;
use bigdecimal::BigDecimal;
use byteorder::{BigEndian, ReadBytesExt};
use chrono::{DateTime, Timelike, Utc};
use composite::CompositeType;
use geo_types::geometry::Point;
use numeric::PgNumeric;
use sea_query::{Alias, ColumnType, SeaRc};
use snafu::prelude::*;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio_postgres::types::FromSql;
use tokio_postgres::types::Kind;
use tokio_postgres::{types::Type, Row};

pub mod builder;
pub mod composite;
pub mod numeric;
pub mod schema;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Failed to build record batch: {source}"))]
    FailedToBuildRecordBatch {
        source: datafusion::arrow::error::ArrowError,
    },

    #[snafu(display("No builder found for index {index}"))]
    NoBuilderForIndex { index: usize },

    #[snafu(display("Failed to downcast builder for {postgres_type}"))]
    FailedToDowncastBuilder { postgres_type: String },

    #[snafu(display("Integer overflow when converting u64 to i64: {source}"))]
    FailedToConvertU64toI64 {
        source: <u64 as convert::TryInto<i64>>::Error,
    },

    #[snafu(display("Integer overflow when converting u128 to i64: {source}"))]
    FailedToConvertU128toI64 {
        source: <u128 as convert::TryInto<i64>>::Error,
    },

    #[snafu(display("Failed to get a row value for {pg_type}: {source}"))]
    FailedToGetRowValue {
        pg_type: Type,
        source: tokio_postgres::Error,
    },

    #[snafu(display("Failed to get a composite row value for {pg_type}: {source}"))]
    FailedToGetCompositeRowValue {
        pg_type: Type,
        source: composite::Error,
    },

    #[snafu(display("Failed to parse raw Postgres Bytes as BigDecimal: {:?}", bytes))]
    FailedToParseBigDecimalFromPostgres { bytes: Vec<u8> },

    #[snafu(display("Cannot represent BigDecimal as i128: {big_decimal}"))]
    FailedToConvertBigDecimalToI128 { big_decimal: BigDecimal },

    #[snafu(display("Failed to find field {column_name} in schema"))]
    FailedToFindFieldInSchema { column_name: String },

    #[snafu(display("No Arrow field found for index {index}"))]
    NoArrowFieldForIndex { index: usize },

    #[snafu(display("No PostgreSQL scale found for index {index}"))]
    NoPostgresScaleForIndex { index: usize },

    #[snafu(display("No column name for index: {index}"))]
    NoColumnNameForIndex { index: usize },

    #[snafu(display(
        "Expected Utf8 intermediate array for JSON List<Struct> column '{column_name}'"
    ))]
    InvalidJsonListStructIntermediateArray { column_name: String },

    #[snafu(display("Failed to decode JSON List<Struct> for column '{column_name}': {source}"))]
    FailedToDecodeJsonListStruct {
        column_name: String,
        source: arrow::error::ArrowError,
    },

    #[snafu(display("The field '{field_name}' has an unsupported data type: {data_type}."))]
    UnsupportedDataType {
        data_type: String,
        field_name: String,
    },

    #[snafu(display(
        "Failed to append a value to the enum dictionary of column '{column_name}' \
         (an Int8 dictionary key holds at most 128 distinct enum labels per batch): {source}"
    ))]
    FailedToAppendEnumValue {
        column_name: String,
        source: arrow::error::ArrowError,
    },

    #[snafu(display("Failed to convert a NUMERIC value of column '{column_name}': {source}"))]
    FailedToConvertNumeric {
        column_name: String,
        source: numeric::NumericError,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

macro_rules! handle_primitive_type {
    ($builder:expr, $type:expr, $builder_ty:ty, $value_ty:ty, $row:expr, $index:expr) => {{
        let Some(builder) = $builder else {
            return NoBuilderForIndexSnafu { index: $index }.fail();
        };
        let Some(builder) = builder.as_any_mut().downcast_mut::<$builder_ty>() else {
            return FailedToDowncastBuilderSnafu {
                postgres_type: format!("{:?}", $type),
            }
            .fail();
        };
        let v: Option<$value_ty> = $row
            .try_get($index)
            .context(FailedToGetRowValueSnafu { pg_type: $type })?;

        match v {
            Some(v) => builder.append_value(v),
            None => builder.append_null(),
        }
    }};
}

macro_rules! handle_primitive_array_type {
    ($type:expr, $builder:expr, $row:expr, $i:expr, $list_builder:ty, $value_type:ty) => {{
        let Some(builder) = $builder else {
            return NoBuilderForIndexSnafu { index: $i }.fail();
        };
        let Some(builder) = builder.as_any_mut().downcast_mut::<$list_builder>() else {
            return FailedToDowncastBuilderSnafu {
                postgres_type: format!("{:?}", $type),
            }
            .fail();
        };
        let v: ArrayCell<$value_type> = $row
            .try_get($i)
            .context(FailedToGetRowValueSnafu { pg_type: $type })?;
        append_list_cell(builder, v);
    }};
}

// `$composite_type` is an `Option<&CompositeType>`: `None` is a SQL NULL
// composite, for which every child builder still needs a (null) entry so it
// stays the same length as the parent `StructBuilder`.
macro_rules! handle_composite_type {
    ($BuilderType:ty, $ValueType:ty, $pg_type:expr, $composite_type:expr, $builder:expr, $idx:expr, $field_name:expr) => {{
        let Some(field_builder) = $builder.field_builder::<$BuilderType>($idx) else {
            return FailedToDowncastBuilderSnafu {
                postgres_type: format!("{}", $pg_type),
            }
            .fail();
        };
        let v: Option<$ValueType> = match $composite_type {
            Some(composite) => {
                composite
                    .try_get($field_name)
                    .context(FailedToGetCompositeRowValueSnafu {
                        pg_type: $pg_type.clone(),
                    })?
            }
            None => None,
        };
        match v {
            Some(v) => field_builder.append_value(v),
            None => field_builder.append_null(),
        }
    }};
}

macro_rules! handle_composite_types {
    ($field_type:expr, $pg_type:expr, $composite_type:expr, $builder:expr, $idx:expr, $field_name:expr, $column_name:expr, $($DataType:ident => ($BuilderType:ty, $ValueType:ty)),*) => {
        match $field_type {
            $(
                DataType::$DataType => {
                    handle_composite_type!(
                        $BuilderType,
                        $ValueType,
                        $pg_type,
                        $composite_type,
                        $builder,
                        $idx,
                        $field_name
                    );
                }
            )*
            // A child type that is accepted by the schema mapping but has no
            // decoder here is an error for this query, never a panic: the
            // release profile is `panic = "abort"`, so `unimplemented!()`
            // here used to kill the whole process (TBD-39 P03).
            _ => {
                return UnsupportedDataTypeSnafu {
                    data_type: format!("{:?}", $field_type),
                    field_name: format!("{}.{}", $column_name, $field_name),
                }
                .fail();
            }
        }
    }
}

/// Appends one value of a composite (row-type) column to its `StructBuilder`.
///
/// `composite == None` is a SQL NULL composite. Arrow requires every child
/// builder to receive an entry for every parent slot, valid or null, or
/// `StructBuilder::finish` panics with "unequal lengths"; with
/// `panic = "abort"` that panic used to take down the whole process
/// (TBD-39 P02), which is why a bare `StructBuilder::append_null` is not
/// enough here.
fn append_composite_row(
    builder: &mut StructBuilder,
    column_name: &str,
    fields: &[tokio_postgres::types::Field],
    composite: Option<&CompositeType<'_>>,
) -> Result<()> {
    for (idx, field) in fields.iter().enumerate() {
        let field_name = field.name();
        let Some(field_type) = map_column_type_to_data_type(field.type_(), field_name)? else {
            return FailedToDowncastBuilderSnafu {
                postgres_type: format!("{}", field.type_()),
            }
            .fail();
        };

        handle_composite_types!(
            field_type,
            field.type_(),
            composite,
            builder,
            idx,
            field_name,
            column_name,
            Boolean => (BooleanBuilder, bool),
            Int8 => (Int8Builder, i8),
            Int16 => (Int16Builder, i16),
            Int32 => (Int32Builder, i32),
            Int64 => (Int64Builder, i64),
            UInt32 => (UInt32Builder, u32),
            Float32 => (Float32Builder, f32),
            Float64 => (Float64Builder, f64),
            Binary => (BinaryBuilder, Vec<u8>),
            LargeBinary => (LargeBinaryBuilder, Vec<u8>),
            Utf8 => (StringBuilder, String),
            LargeUtf8 => (LargeStringBuilder, String)
        );
    }
    builder.append(composite.is_some());
    Ok(())
}

/// Appends one enum label (or NULL) to an enum column's dictionary builder.
///
/// Uses the fallible `append`: `append_value` panics on dictionary-key
/// overflow, and with `panic = "abort"` that killed the whole process when
/// one batch held more distinct labels than the `Int8` key can index
/// (TBD-39 P04). Overflow is now an error for this query only.
fn append_enum_value(
    builder: &mut StringDictionaryBuilder<Int8Type>,
    column_name: &str,
    value: Option<String>,
) -> Result<()> {
    match value {
        Some(label) => {
            builder
                .append(label)
                .context(FailedToAppendEnumValueSnafu {
                    column_name: column_name.to_string(),
                })?;
        }
        None => builder.append_null(),
    }
    Ok(())
}

/// The Rust type a one-dimensional array cell is decoded into: `None` is a
/// SQL NULL array and every element may be NULL (`{1,NULL,3}`). Decoding
/// `Option<Vec<T>>` instead failed the whole query on the first NULL
/// element (Rustrino patch, RUSTRINO_PATCH.md Patch 10).
type ArrayCell<T> = Option<Vec<Option<T>>>;

/// Appends one array cell to a `ListBuilder`; NULL elements become null
/// list items, a NULL array a null list.
fn append_list_cell<B, T>(builder: &mut ListBuilder<B>, cell: ArrayCell<T>)
where
    B: ArrayBuilder + Extend<Option<T>>,
{
    match cell {
        Some(items) => builder.append_value(items),
        None => builder.append_null(),
    }
}

/// Converts Postgres `Row`s to an Arrow `RecordBatch`. Assumes that all rows have the same schema and
/// sets the schema based on the first row.
///
/// # Errors
///
/// Returns an error if there is a failure in converting the rows to a `RecordBatch`.
#[allow(clippy::too_many_lines)]
pub fn rows_to_arrow(rows: &[Row], projected_schema: &Option<SchemaRef>) -> Result<RecordBatch> {
    let mut arrow_fields: Vec<Option<Field>> = Vec::new();
    let mut arrow_columns_builders: Vec<Option<Box<dyn ArrayBuilder>>> = Vec::new();
    let mut postgres_types: Vec<Type> = Vec::new();
    // `Decimal128(precision, scale)` of each NUMERIC / NUMERIC[] column.
    let mut numeric_targets: Vec<Option<(u8, i8)>> = Vec::new();
    let mut column_names: Vec<String> = Vec::new();
    let mut projected_json_list_struct_fields: Vec<Option<Arc<Field>>> = Vec::new();

    if !rows.is_empty() {
        let row = &rows[0];
        for column in row.columns() {
            let column_name = column.name();
            let column_type = column.type_();
            let projected_json_list_struct_field =
                projected_list_struct_field(projected_schema, column_name, column_type);

            let mut numeric_target: Option<(u8, i8)> = None;

            // A NUMERIC column is always decoded into the Decimal128 type the
            // projected schema declares for it (the same mapping as
            // `schema::parse_numeric_type`), and into the unconstrained
            // `numeric` mapping when there is none. It used to take its scale
            // from the first row and silently rescale every other row to it.
            let mut data_type = if *column_type == Type::NUMERIC
                || *column_type == Type::NUMERIC_ARRAY
            {
                let is_array = *column_type == Type::NUMERIC_ARRAY;
                let (precision, scale) = projected_schema
                    .as_ref()
                    .and_then(|schema| {
                        if is_array {
                            get_decimal_array_column_precision_and_scale(column_name, schema)
                        } else {
                            get_decimal_column_precision_and_scale(column_name, schema)
                        }
                    })
                    .unwrap_or(schema::UNCONSTRAINED_NUMERIC_DECIMAL128);
                numeric::validate_decimal128_target(precision, scale).context(
                    FailedToConvertNumericSnafu {
                        column_name: column_name.to_string(),
                    },
                )?;
                numeric_target = Some((precision, scale));
                let decimal = DataType::Decimal128(precision, scale);
                Some(if is_array {
                    DataType::List(Arc::new(Field::new("item", decimal, true)))
                } else {
                    decimal
                })
            } else {
                map_column_type_to_data_type(column_type, column_name)?
            };

            if projected_json_list_struct_field.is_some() {
                // Keep JSON/JSONB collection in a temporary Utf8 builder and
                // decode into typed List<Struct> after row collection.
                data_type = Some(DataType::Utf8);
            }

            match &data_type {
                Some(data_type) => {
                    arrow_fields.push(Some(Field::new(column_name, data_type.clone(), true)));
                }
                None => arrow_fields.push(None),
            }
            numeric_targets.push(numeric_target);
            arrow_columns_builders
                .push(map_data_type_to_array_builder_optional(data_type.as_ref()));
            postgres_types.push(column_type.clone());
            column_names.push(column_name.to_string());
            projected_json_list_struct_fields.push(projected_json_list_struct_field);
        }
    }

    for row in rows {
        for (i, postgres_type) in postgres_types.iter().enumerate() {
            let Some(builder) = arrow_columns_builders.get_mut(i) else {
                return NoBuilderForIndexSnafu { index: i }.fail();
            };

            let Some(arrow_field) = arrow_fields.get_mut(i) else {
                return NoArrowFieldForIndexSnafu { index: i }.fail();
            };

            let Some(numeric_target) = numeric_targets.get(i).copied() else {
                return NoPostgresScaleForIndexSnafu { index: i }.fail();
            };

            match *postgres_type {
                Type::INT2 => {
                    handle_primitive_type!(builder, Type::INT2, Int16Builder, i16, row, i);
                }
                Type::INT4 => {
                    handle_primitive_type!(builder, Type::INT4, Int32Builder, i32, row, i);
                }
                Type::INT8 => {
                    handle_primitive_type!(builder, Type::INT8, Int64Builder, i64, row, i);
                }
                Type::OID => {
                    handle_primitive_type!(builder, Type::OID, UInt32Builder, u32, row, i);
                }
                Type::XID => {
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder.as_any_mut().downcast_mut::<UInt32Builder>() else {
                        return FailedToDowncastBuilderSnafu {
                            postgres_type: format!("{postgres_type}"),
                        }
                        .fail();
                    };
                    let v = row
                        .try_get::<usize, Option<XidFromSql>>(i)
                        .with_context(|_| FailedToGetRowValueSnafu { pg_type: Type::XID })?;

                    match v {
                        Some(v) => {
                            builder.append_value(v.xid);
                        }
                        None => builder.append_null(),
                    }
                }
                Type::FLOAT4 => {
                    handle_primitive_type!(builder, Type::FLOAT4, Float32Builder, f32, row, i);
                }
                Type::FLOAT8 => {
                    handle_primitive_type!(builder, Type::FLOAT8, Float64Builder, f64, row, i);
                }
                Type::CHAR => {
                    handle_primitive_type!(builder, Type::CHAR, Int8Builder, i8, row, i);
                }
                Type::TEXT => {
                    handle_primitive_type!(builder, Type::TEXT, StringBuilder, &str, row, i);
                }
                Type::VARCHAR => {
                    handle_primitive_type!(builder, Type::VARCHAR, StringBuilder, &str, row, i);
                }
                Type::NAME => {
                    handle_primitive_type!(builder, Type::NAME, StringBuilder, &str, row, i);
                }
                Type::BYTEA => {
                    handle_primitive_type!(builder, Type::BYTEA, BinaryBuilder, Vec<u8>, row, i);
                }
                Type::BPCHAR => {
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder.as_any_mut().downcast_mut::<StringBuilder>() else {
                        return FailedToDowncastBuilderSnafu {
                            postgres_type: format!("{postgres_type}"),
                        }
                        .fail();
                    };
                    let v: Option<&str> = row.try_get(i).context(FailedToGetRowValueSnafu {
                        pg_type: Type::BPCHAR,
                    })?;

                    match v {
                        Some(v) => builder.append_value(v.trim_end()),
                        None => builder.append_null(),
                    }
                }
                Type::BOOL => {
                    handle_primitive_type!(builder, Type::BOOL, BooleanBuilder, bool, row, i);
                }
                Type::MONEY => {
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder.as_any_mut().downcast_mut::<Int64Builder>() else {
                        return FailedToDowncastBuilderSnafu {
                            postgres_type: format!("{postgres_type}"),
                        }
                        .fail();
                    };
                    let v = row
                        .try_get::<usize, Option<MoneyFromSql>>(i)
                        .with_context(|_| FailedToGetRowValueSnafu {
                            pg_type: Type::MONEY,
                        })?;

                    match v {
                        Some(v) => {
                            builder.append_value(v.cash_value);
                        }
                        None => builder.append_null(),
                    }
                }
                // Schema validation will only allow JSONB columns when `UnsupportedTypeAction` is set to `String`, so it is safe to handle JSONB here as strings.
                Type::JSON | Type::JSONB => {
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder.as_any_mut().downcast_mut::<StringBuilder>() else {
                        return FailedToDowncastBuilderSnafu {
                            postgres_type: format!("{postgres_type}"),
                        }
                        .fail();
                    };
                    let v = row
                        .try_get::<usize, Option<JsonbRawString>>(i)
                        .with_context(|_| FailedToGetRowValueSnafu {
                            pg_type: postgres_type.clone(),
                        })?;

                    match v {
                        Some(v) => builder.append_value(v.0),
                        None => builder.append_null(),
                    }
                }
                Type::TIME => {
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder
                        .as_any_mut()
                        .downcast_mut::<Time64NanosecondBuilder>()
                    else {
                        return FailedToDowncastBuilderSnafu {
                            postgres_type: format!("{postgres_type}"),
                        }
                        .fail();
                    };
                    let v = row
                        .try_get::<usize, Option<chrono::NaiveTime>>(i)
                        .with_context(|_| FailedToGetRowValueSnafu {
                            pg_type: Type::TIME,
                        })?;

                    match v {
                        Some(v) => {
                            let timestamp: i64 = i64::from(v.num_seconds_from_midnight())
                                * 1_000_000_000
                                + i64::from(v.nanosecond());
                            builder.append_value(timestamp);
                        }
                        None => builder.append_null(),
                    }
                }
                Type::POINT => {
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder
                        .as_any_mut()
                        .downcast_mut::<FixedSizeListBuilder<Float64Builder>>()
                    else {
                        return FailedToDowncastBuilderSnafu {
                            postgres_type: format!("{postgres_type}"),
                        }
                        .fail();
                    };

                    let v = row.try_get::<usize, Option<Point>>(i).with_context(|_| {
                        FailedToGetRowValueSnafu {
                            pg_type: Type::POINT,
                        }
                    })?;

                    if let Some(v) = v {
                        builder.values().append_value(v.x());
                        builder.values().append_value(v.y());
                        builder.append(true);
                    } else {
                        builder.values().append_null();
                        builder.values().append_null();
                        builder.append(false);
                    }
                }
                Type::INTERVAL => {
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder
                        .as_any_mut()
                        .downcast_mut::<IntervalMonthDayNanoBuilder>()
                    else {
                        return FailedToDowncastBuilderSnafu {
                            postgres_type: format!("{postgres_type}"),
                        }
                        .fail();
                    };

                    let v: Option<IntervalFromSql> =
                        row.try_get(i).context(FailedToGetRowValueSnafu {
                            pg_type: Type::INTERVAL,
                        })?;
                    match v {
                        Some(v) => {
                            let interval_month_day_nano = IntervalMonthDayNanoType::make_value(
                                v.month,
                                v.day,
                                v.time * 1_000,
                            );
                            builder.append_value(interval_month_day_nano);
                        }
                        None => builder.append_null(),
                    }
                }
                // NUMERIC is decoded by `numeric::PgNumeric`, not
                // `rust_decimal`: its `FromSql` panics on large values (1e32
                // aborted the process) and its 28-digit mantissa silently
                // shifted magnitudes (792281626 -> 79228162.6). See numeric.rs.
                Type::NUMERIC => {
                    let Some((precision, scale)) = numeric_target else {
                        return NoPostgresScaleForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder.as_any_mut().downcast_mut::<Decimal128Builder>()
                    else {
                        return FailedToDowncastBuilderSnafu {
                            postgres_type: format!("{postgres_type}"),
                        }
                        .fail();
                    };
                    let v: Option<PgNumeric> = row.try_get(i).context(FailedToGetRowValueSnafu {
                        pg_type: Type::NUMERIC,
                    })?;
                    numeric::append_numeric(builder, v.as_ref(), precision, scale).context(
                        FailedToConvertNumericSnafu {
                            column_name: column_names[i].clone(),
                        },
                    )?;
                }
                Type::NUMERIC_ARRAY => {
                    let Some((precision, scale)) = numeric_target else {
                        return NoPostgresScaleForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder
                        .as_any_mut()
                        .downcast_mut::<ListBuilder<Decimal128Builder>>()
                    else {
                        return FailedToDowncastBuilderSnafu {
                            postgres_type: format!("{postgres_type}"),
                        }
                        .fail();
                    };
                    let v: Option<Vec<Option<PgNumeric>>> =
                        row.try_get(i).context(FailedToGetRowValueSnafu {
                            pg_type: Type::NUMERIC_ARRAY,
                        })?;
                    numeric::append_numeric_list(builder, v.as_deref(), precision, scale).context(
                        FailedToConvertNumericSnafu {
                            column_name: column_names[i].clone(),
                        },
                    )?;
                }
                Type::TIMESTAMP => {
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder
                        .as_any_mut()
                        .downcast_mut::<TimestampNanosecondBuilder>()
                    else {
                        return FailedToDowncastBuilderSnafu {
                            postgres_type: format!("{postgres_type}"),
                        }
                        .fail();
                    };
                    let v = row
                        .try_get::<usize, Option<SystemTime>>(i)
                        .with_context(|_| FailedToGetRowValueSnafu {
                            pg_type: Type::TIMESTAMP,
                        })?;

                    match v {
                        Some(v) => {
                            if let Ok(v) = v.duration_since(UNIX_EPOCH) {
                                let timestamp: i64 = v
                                    .as_nanos()
                                    .try_into()
                                    .context(FailedToConvertU128toI64Snafu)?;
                                builder.append_value(timestamp);
                            }
                        }
                        None => builder.append_null(),
                    }
                }
                Type::TIMESTAMPTZ => {
                    let v = row
                        .try_get::<usize, Option<DateTime<Utc>>>(i)
                        .with_context(|_| FailedToGetRowValueSnafu {
                            pg_type: Type::TIMESTAMPTZ,
                        })?;

                    let timestamptz_builder = builder.get_or_insert_with(|| {
                        Box::new(TimestampNanosecondBuilder::new().with_timezone("UTC"))
                    });

                    let Some(timestamptz_builder) = timestamptz_builder
                        .as_any_mut()
                        .downcast_mut::<TimestampNanosecondBuilder>()
                    else {
                        return FailedToDowncastBuilderSnafu {
                            postgres_type: format!("{postgres_type}"),
                        }
                        .fail();
                    };

                    if arrow_field.is_none() {
                        let Some(field_name) = column_names.get(i) else {
                            return NoColumnNameForIndexSnafu { index: i }.fail();
                        };
                        let new_arrow_field = Field::new(
                            field_name,
                            DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
                            true,
                        );

                        *arrow_field = Some(new_arrow_field);
                    }

                    match v {
                        Some(v) => {
                            let utc_timestamp =
                                v.to_utc().timestamp_nanos_opt().unwrap_or_default();
                            timestamptz_builder.append_value(utc_timestamp);
                        }
                        None => timestamptz_builder.append_null(),
                    }
                }

                Type::DATE => {
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder.as_any_mut().downcast_mut::<Date32Builder>() else {
                        return FailedToDowncastBuilderSnafu {
                            postgres_type: format!("{postgres_type}"),
                        }
                        .fail();
                    };
                    let v = row.try_get::<usize, Option<chrono::NaiveDate>>(i).context(
                        FailedToGetRowValueSnafu {
                            pg_type: Type::DATE,
                        },
                    )?;

                    match v {
                        Some(v) => builder.append_value(Date32Type::from_naive_date(v)),
                        None => builder.append_null(),
                    }
                }
                Type::UUID => {
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder.as_any_mut().downcast_mut::<StringBuilder>() else {
                        return FailedToDowncastBuilderSnafu {
                            postgres_type: format!("{postgres_type}"),
                        }
                        .fail();
                    };
                    let v = row.try_get::<usize, Option<uuid::Uuid>>(i).context(
                        FailedToGetRowValueSnafu {
                            pg_type: Type::UUID,
                        },
                    )?;

                    match v {
                        Some(v) => builder.append_value(v.to_string()),
                        None => builder.append_null(),
                    }
                }
                Type::INT2_ARRAY => handle_primitive_array_type!(
                    Type::INT2_ARRAY,
                    builder,
                    row,
                    i,
                    ListBuilder<Int16Builder>,
                    i16
                ),
                Type::INT4_ARRAY => handle_primitive_array_type!(
                    Type::INT4_ARRAY,
                    builder,
                    row,
                    i,
                    ListBuilder<Int32Builder>,
                    i32
                ),
                Type::INT8_ARRAY => handle_primitive_array_type!(
                    Type::INT8_ARRAY,
                    builder,
                    row,
                    i,
                    ListBuilder<Int64Builder>,
                    i64
                ),
                Type::OID_ARRAY => handle_primitive_array_type!(
                    Type::OID_ARRAY,
                    builder,
                    row,
                    i,
                    ListBuilder<UInt32Builder>,
                    u32
                ),
                Type::FLOAT4_ARRAY => handle_primitive_array_type!(
                    Type::FLOAT4_ARRAY,
                    builder,
                    row,
                    i,
                    ListBuilder<Float32Builder>,
                    f32
                ),
                Type::FLOAT8_ARRAY => handle_primitive_array_type!(
                    Type::FLOAT8_ARRAY,
                    builder,
                    row,
                    i,
                    ListBuilder<Float64Builder>,
                    f64
                ),
                Type::TEXT_ARRAY => handle_primitive_array_type!(
                    Type::TEXT_ARRAY,
                    builder,
                    row,
                    i,
                    ListBuilder<StringBuilder>,
                    String
                ),
                Type::BOOL_ARRAY => handle_primitive_array_type!(
                    Type::BOOL_ARRAY,
                    builder,
                    row,
                    i,
                    ListBuilder<BooleanBuilder>,
                    bool
                ),
                Type::BYTEA_ARRAY => handle_primitive_array_type!(
                    Type::BYTEA_ARRAY,
                    builder,
                    row,
                    i,
                    ListBuilder<BinaryBuilder>,
                    Vec<u8>
                ),
                _ if matches!(postgres_type.name(), "geometry" | "geography") => {
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder.as_any_mut().downcast_mut::<BinaryBuilder>() else {
                        return FailedToDowncastBuilderSnafu {
                            postgres_type: format!("{postgres_type}"),
                        }
                        .fail();
                    };
                    let v = row.try_get::<usize, Option<GeometryFromSql>>(i).context(
                        FailedToGetRowValueSnafu {
                            pg_type: postgres_type.clone(),
                        },
                    )?;

                    match v {
                        Some(v) => builder.append_value(v.wkb),
                        None => builder.append_null(),
                    }
                }
                _ if matches!(postgres_type.name(), "_geometry" | "_geography") => {
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder
                        .as_any_mut()
                        .downcast_mut::<ListBuilder<BinaryBuilder>>()
                    else {
                        return FailedToDowncastBuilderSnafu {
                            postgres_type: format!("{postgres_type}"),
                        }
                        .fail();
                    };
                    let v: ArrayCell<GeometryFromSql> =
                        row.try_get(i).context(FailedToGetRowValueSnafu {
                            pg_type: postgres_type.clone(),
                        })?;
                    let wkb = v.map(|items| {
                        items
                            .into_iter()
                            .map(|item| item.map(|geometry| geometry.wkb))
                            .collect::<Vec<_>>()
                    });
                    append_list_cell(builder, wkb);
                }
                _ => match *postgres_type.kind() {
                    Kind::Composite(ref pg_fields) => {
                        let Some(builder) = builder else {
                            return NoBuilderForIndexSnafu { index: i }.fail();
                        };
                        let Some(builder) = builder.as_any_mut().downcast_mut::<StructBuilder>()
                        else {
                            return FailedToDowncastBuilderSnafu {
                                postgres_type: format!("{postgres_type}"),
                            }
                            .fail();
                        };

                        let v = row.try_get::<usize, Option<CompositeType>>(i).context(
                            FailedToGetRowValueSnafu {
                                pg_type: postgres_type.clone(),
                            },
                        )?;

                        append_composite_row(builder, &column_names[i], pg_fields, v.as_ref())?;
                    }
                    Kind::Enum(_) => {
                        let Some(builder) = builder else {
                            return NoBuilderForIndexSnafu { index: i }.fail();
                        };
                        let Some(builder) = builder
                            .as_any_mut()
                            .downcast_mut::<StringDictionaryBuilder<Int8Type>>()
                        else {
                            return FailedToDowncastBuilderSnafu {
                                postgres_type: format!("{postgres_type}"),
                            }
                            .fail();
                        };

                        let v = row.try_get::<usize, Option<EnumValueFromSql>>(i).context(
                            FailedToGetRowValueSnafu {
                                pg_type: postgres_type.clone(),
                            },
                        )?;

                        append_enum_value(builder, &column_names[i], v.map(|v| v.enum_value))?;
                    }
                    _ => {
                        return UnsupportedDataTypeSnafu {
                            data_type: postgres_type.to_string(),
                            field_name: column_names[i].clone(),
                        }
                        .fail();
                    }
                },
            }
        }
    }

    let mut columns: Vec<ArrayRef> = Vec::new();
    let mut finalized_fields: Vec<Field> = Vec::new();
    for (i, builder) in arrow_columns_builders.into_iter().enumerate() {
        let Some(mut builder) = builder else {
            continue;
        };

        let mut array = builder.finish();
        let Some(mut arrow_field) = arrow_fields.get(i).cloned().flatten() else {
            return NoArrowFieldForIndexSnafu { index: i }.fail();
        };

        if let Some(projected_field) = projected_json_list_struct_fields.get(i).cloned().flatten() {
            let Some(string_array) = array.as_any().downcast_ref::<StringArray>() else {
                return InvalidJsonListStructIntermediateArraySnafu {
                    column_name: projected_field.name().to_string(),
                }
                .fail();
            };

            let list_item_field = match projected_field.data_type() {
                DataType::List(list_item_field) => list_item_field.as_ref(),
                _ => {
                    return UnsupportedDataTypeSnafu {
                        data_type: projected_field.data_type().to_string(),
                        field_name: projected_field.name().to_string(),
                    }
                    .fail();
                }
            };

            array = decode_json_list_of_struct(string_array, list_item_field).context(
                FailedToDecodeJsonListStructSnafu {
                    column_name: projected_field.name().to_string(),
                },
            )?;
            arrow_field = projected_field.as_ref().clone();
        }

        columns.push(array);
        finalized_fields.push(arrow_field);
    }

    let options = &RecordBatchOptions::new().with_row_count(Some(rows.len()));
    match RecordBatch::try_new_with_options(
        Arc::new(Schema::new(finalized_fields)),
        columns,
        options,
    ) {
        Ok(record_batch) => Ok(record_batch),
        Err(e) => Err(e).context(FailedToBuildRecordBatchSnafu),
    }
}

fn projected_list_struct_field(
    projected_schema: &Option<SchemaRef>,
    column_name: &str,
    column_type: &Type,
) -> Option<Arc<Field>> {
    if !matches!(*column_type, Type::JSON | Type::JSONB) {
        return None;
    }

    let schema = projected_schema.as_ref()?;
    let field = Arc::new(schema.field_with_name(column_name).ok()?.clone());
    match field.data_type() {
        DataType::List(item_field) if matches!(item_field.data_type(), DataType::Struct(_)) => {
            Some(field)
        }
        _ => None,
    }
}

/// Decodes a `StringArray` of JSON list-of-struct values into a typed
/// `List<Struct>` Arrow array using a single batch NDJSON decode.
///
/// Null entries in `string_array` are emitted as the JSON literal `null` in the
/// NDJSON buffer, which the `arrow_json` decoder interprets as a null list
/// element — no post-hoc `take` reindexing required.
fn decode_json_list_of_struct(
    string_array: &StringArray,
    list_item_field: &Field,
) -> std::result::Result<ArrayRef, arrow::error::ArrowError> {
    // The list field name is unused — the caller overwrites the field from the
    // projected schema.  We only need the data type for the decoder.
    let list_field = Arc::new(Field::new_list(
        "_",
        Arc::new(list_item_field.clone()),
        true,
    ));

    if string_array.is_empty() {
        return Ok(new_null_array(list_field.data_type(), 0));
    }

    if string_array.null_count() == string_array.len() {
        return Ok(new_null_array(list_field.data_type(), string_array.len()));
    }

    let mut decoder = ReaderBuilder::new_with_field(list_field)
        .with_batch_size(string_array.len())
        .build_decoder()
        .map_err(|e| {
            arrow::error::ArrowError::CastError(format!("Failed to create decoder: {e}"))
        })?;

    // Build NDJSON buffer: non-null rows get their JSON, null rows get "null".
    let ndjson_capacity: usize = string_array
        .iter()
        .map(|value| value.map_or(4, str::len) + 1)
        .sum();
    let mut ndjson = Vec::with_capacity(ndjson_capacity);
    for value in string_array {
        match value {
            Some(s) => ndjson.extend_from_slice(s.as_bytes()),
            None => ndjson.extend_from_slice(b"null"),
        }
        ndjson.push(b'\n');
    }

    decoder
        .decode(&ndjson)
        .map_err(|e| arrow::error::ArrowError::CastError(format!("Failed to decode value: {e}")))?;

    let batch = decoder.flush().map_err(|e| {
        arrow::error::ArrowError::CastError(format!("Failed to flush JSON decoder: {e}"))
    })?;

    match batch {
        Some(batch) if batch.num_rows() == string_array.len() => Ok(Arc::clone(batch.column(0))),
        Some(batch) => Err(arrow::error::ArrowError::CastError(format!(
            "expected {} rows, got {}",
            string_array.len(),
            batch.num_rows()
        ))),
        None => Err(arrow::error::ArrowError::CastError(
            "JSON decoder produced no output for non-empty input".into(),
        )),
    }
}

fn map_column_type_to_data_type(column_type: &Type, field_name: &str) -> Result<Option<DataType>> {
    match *column_type {
        Type::INT2 => Ok(Some(DataType::Int16)),
        Type::INT4 => Ok(Some(DataType::Int32)),
        Type::INT8 | Type::MONEY => Ok(Some(DataType::Int64)),
        Type::OID | Type::XID => Ok(Some(DataType::UInt32)),
        Type::FLOAT4 => Ok(Some(DataType::Float32)),
        Type::FLOAT8 => Ok(Some(DataType::Float64)),
        Type::CHAR => Ok(Some(DataType::Int8)),
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::UUID | Type::NAME => {
            Ok(Some(DataType::Utf8))
        }
        Type::BYTEA => Ok(Some(DataType::Binary)),
        Type::BOOL => Ok(Some(DataType::Boolean)),
        // Schema validation will only allow JSONB columns when `UnsupportedTypeAction` is set to `String`, so it is safe to handle JSONB here as strings.
        Type::JSON | Type::JSONB => Ok(Some(DataType::Utf8)),
        // NUMERIC / NUMERIC[] columns get their Decimal128 type in
        // `rows_to_arrow` (from the projected schema); as a composite child
        // they have no decoder.
        Type::NUMERIC => Ok(None),
        Type::NUMERIC_ARRAY => Ok(None),
        Type::TIMESTAMPTZ => Ok(Some(DataType::Timestamp(
            TimeUnit::Nanosecond,
            Some(Arc::from("UTC")),
        ))),
        // We get a SystemTime that we can always convert into milliseconds
        Type::TIMESTAMP => Ok(Some(DataType::Timestamp(TimeUnit::Nanosecond, None))),
        Type::DATE => Ok(Some(DataType::Date32)),
        Type::TIME => Ok(Some(DataType::Time64(TimeUnit::Nanosecond))),
        Type::INTERVAL => Ok(Some(DataType::Interval(IntervalUnit::MonthDayNano))),
        Type::POINT => Ok(Some(DataType::FixedSizeList(
            Arc::new(Field::new("item", DataType::Float64, true)),
            2,
        ))),
        Type::PG_NODE_TREE => Ok(Some(DataType::Utf8)),
        Type::INT2_ARRAY => Ok(Some(DataType::List(Arc::new(Field::new(
            "item",
            DataType::Int16,
            true,
        ))))),
        Type::INT4_ARRAY => Ok(Some(DataType::List(Arc::new(Field::new(
            "item",
            DataType::Int32,
            true,
        ))))),
        Type::INT8_ARRAY => Ok(Some(DataType::List(Arc::new(Field::new(
            "item",
            DataType::Int64,
            true,
        ))))),
        Type::OID_ARRAY => Ok(Some(DataType::List(Arc::new(Field::new(
            "item",
            DataType::UInt32,
            true,
        ))))),
        Type::FLOAT4_ARRAY => Ok(Some(DataType::List(Arc::new(Field::new(
            "item",
            DataType::Float32,
            true,
        ))))),
        Type::FLOAT8_ARRAY => Ok(Some(DataType::List(Arc::new(Field::new(
            "item",
            DataType::Float64,
            true,
        ))))),
        Type::TEXT_ARRAY => Ok(Some(DataType::List(Arc::new(Field::new(
            "item",
            DataType::Utf8,
            true,
        ))))),
        Type::BOOL_ARRAY => Ok(Some(DataType::List(Arc::new(Field::new(
            "item",
            DataType::Boolean,
            true,
        ))))),
        Type::BYTEA_ARRAY => Ok(Some(DataType::List(Arc::new(Field::new(
            "item",
            DataType::Binary,
            true,
        ))))),
        _ if matches!(column_type.name(), "geometry" | "geography") => Ok(Some(DataType::Binary)),
        _ if matches!(column_type.name(), "_geometry" | "_geography") => Ok(Some(DataType::List(
            Arc::new(Field::new("item", DataType::Binary, true)),
        ))),
        _ => match *column_type.kind() {
            Kind::Composite(ref fields) => {
                let mut arrow_fields = Vec::new();
                for field in fields {
                    let field_name = field.name();
                    let field_type = map_column_type_to_data_type(field.type_(), field_name)?;
                    match field_type {
                        Some(field_type) => {
                            arrow_fields.push(Field::new(field_name, field_type, true));
                        }
                        None => {
                            return UnsupportedDataTypeSnafu {
                                data_type: field.type_().to_string(),
                                field_name: field_name.to_string(),
                            }
                            .fail();
                        }
                    }
                }
                Ok(Some(DataType::Struct(arrow_fields.into())))
            }
            Kind::Enum(_) => Ok(Some(DataType::Dictionary(
                Box::new(DataType::Int8),
                Box::new(DataType::Utf8),
            ))),
            _ => UnsupportedDataTypeSnafu {
                data_type: column_type.to_string(),
                field_name: field_name.to_string(),
            }
            .fail(),
        },
    }
}

pub(crate) fn map_data_type_to_column_type_postgres(
    data_type: &DataType,
    table_name: &str,
    field_name: &str,
) -> ColumnType {
    match data_type {
        DataType::Struct(_) => ColumnType::Custom(SeaRc::new(Alias::new(
            get_postgres_composite_type_name(table_name, field_name),
        ))),
        _ => map_data_type_to_column_type(data_type),
    }
}

#[must_use]
pub(crate) fn get_postgres_composite_type_name(table_name: &str, field_name: &str) -> String {
    format!("struct_{table_name}_{field_name}")
}

/// Extracts the raw JSON string from Postgres JSON/JSONB wire format without
/// parsing through `serde_json::Value`. JSONB prepends a `0x01` version byte
/// which is stripped; JSON is returned as-is.
#[derive(Debug)]
struct JsonbRawString(String);

impl<'a> FromSql<'a> for JsonbRawString {
    fn from_sql(
        ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        let json_bytes = if *ty == Type::JSONB {
            if raw.is_empty() || raw[0] != 1 {
                return Err("unsupported JSONB encoding version".into());
            }
            &raw[1..]
        } else {
            raw
        };
        Ok(JsonbRawString(String::from_utf8(json_bytes.to_vec())?))
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::JSON | Type::JSONB)
    }
}

// interval_send - Postgres C (https://github.com/postgres/postgres/blob/master/src/backend/utils/adt/timestamp.c#L1032)
// interval values are internally stored as three integral fields: months, days, and microseconds
struct IntervalFromSql {
    time: i64,
    day: i32,
    month: i32,
}

impl<'a> FromSql<'a> for IntervalFromSql {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        let mut cursor = std::io::Cursor::new(raw);

        let time = cursor.read_i64::<BigEndian>()?;
        let day = cursor.read_i32::<BigEndian>()?;
        let month = cursor.read_i32::<BigEndian>()?;

        Ok(IntervalFromSql { time, day, month })
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::INTERVAL)
    }
}

// cash_send - Postgres C (https://github.com/postgres/postgres/blob/bd8fe12ef3f727ed3658daf9b26beaf2b891e9bc/src/backend/utils/adt/cash.c#L603)
struct MoneyFromSql {
    cash_value: i64,
}

impl<'a> FromSql<'a> for MoneyFromSql {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        let mut cursor = std::io::Cursor::new(raw);
        let cash_value = cursor.read_i64::<BigEndian>()?;
        Ok(MoneyFromSql { cash_value })
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::MONEY)
    }
}

struct EnumValueFromSql {
    enum_value: String,
}

impl<'a> FromSql<'a> for EnumValueFromSql {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        let mut cursor = std::io::Cursor::new(raw);
        let mut enum_value = String::new();
        cursor.read_to_string(&mut enum_value)?;
        Ok(EnumValueFromSql { enum_value })
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty.kind(), Kind::Enum(_))
    }
}

pub struct GeometryFromSql<'a> {
    wkb: &'a [u8],
}

impl<'a> FromSql<'a> for GeometryFromSql<'a> {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(GeometryFromSql { wkb: raw })
    }

    fn accepts(ty: &Type) -> bool {
        matches!(ty.name(), "geometry" | "geography")
    }
}

struct XidFromSql {
    xid: u32,
}

impl<'a> FromSql<'a> for XidFromSql {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        let mut cursor = std::io::Cursor::new(raw);
        let xid = cursor.read_u32::<BigEndian>()?;
        Ok(XidFromSql { xid })
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::XID)
    }
}

fn get_decimal_column_precision_and_scale(
    column_name: &str,
    projected_schema: &SchemaRef,
) -> Option<(u8, i8)> {
    let field = projected_schema.field_with_name(column_name).ok()?;
    match field.data_type() {
        DataType::Decimal128(precision, scale) => Some((*precision, *scale)),
        _ => None,
    }
}

fn get_decimal_array_column_precision_and_scale(
    column_name: &str,
    projected_schema: &SchemaRef,
) -> Option<(u8, i8)> {
    let field = projected_schema.field_with_name(column_name).ok()?;
    match field.data_type() {
        DataType::List(inner_field) | DataType::LargeList(inner_field) => {
            match inner_field.data_type() {
                DataType::Decimal128(precision, scale) => Some((*precision, *scale)),
                _ => None,
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::arrow_sql_gen::arrow::map_data_type_to_array_builder;
    use chrono::NaiveTime;
    use rust_decimal::Decimal;
    use datafusion::arrow::array::{
        Array, BinaryArray, BooleanArray, Float32Array, Float64Array, Int16Array, Int32Array,
        Int64Array, ListArray, StringArray, StructArray, Time64NanosecondArray,
        Time64NanosecondBuilder, UInt32Array,
    };
    use geo_types::{point, polygon, Geometry};
    use geozero::{CoordDimensions, ToWkb};
    use std::str::FromStr;

    #[allow(clippy::cast_possible_truncation)]
    #[tokio::test]
    async fn test_decimal_from_sql() {
        let positive_u16: Vec<u16> = vec![5, 3, 0, 5, 9345, 1293, 2903, 1293, 932];
        let positive_raw: Vec<u8> = positive_u16
            .iter()
            .flat_map(|&x| vec![(x >> 8) as u8, x as u8])
            .collect();
        let positive = Decimal::from_str("9345129329031293.0932").expect("Failed to parse decimal");
        let positive_result = Decimal::from_sql(&Type::NUMERIC, positive_raw.as_slice())
            .expect("Failed to run FromSql");
        assert_eq!(positive_result, positive);

        let negative_u16: Vec<u16> = vec![5, 3, 0x4000, 5, 9345, 1293, 2903, 1293, 932];
        let negative_raw: Vec<u8> = negative_u16
            .iter()
            .flat_map(|&x| vec![(x >> 8) as u8, x as u8])
            .collect();

        let negative =
            Decimal::from_str("-9345129329031293.0932").expect("Failed to parse decimal");
        let negative_result = Decimal::from_sql(&Type::NUMERIC, negative_raw.as_slice())
            .expect("Failed to run FromSql");
        assert_eq!(negative_result, negative);
    }

    #[test]
    fn test_interval_from_sql() {
        let positive_time: i64 = 123_123;
        let positive_day: i32 = 10;
        let positive_month: i32 = 2;

        let mut positive_raw: Vec<u8> = Vec::new();
        positive_raw.extend_from_slice(&positive_time.to_be_bytes());
        positive_raw.extend_from_slice(&positive_day.to_be_bytes());
        positive_raw.extend_from_slice(&positive_month.to_be_bytes());

        let positive_result = IntervalFromSql::from_sql(&Type::INTERVAL, positive_raw.as_slice())
            .expect("Failed to run FromSql");
        assert_eq!(positive_result.day, positive_day);
        assert_eq!(positive_result.time, positive_time);
        assert_eq!(positive_result.month, positive_month);

        let negative_time: i64 = -123_123;
        let negative_day: i32 = -10;
        let negative_month: i32 = -2;

        let mut negative_raw: Vec<u8> = Vec::new();
        negative_raw.extend_from_slice(&negative_time.to_be_bytes());
        negative_raw.extend_from_slice(&negative_day.to_be_bytes());
        negative_raw.extend_from_slice(&negative_month.to_be_bytes());

        let negative_result = IntervalFromSql::from_sql(&Type::INTERVAL, negative_raw.as_slice())
            .expect("Failed to run FromSql");
        assert_eq!(negative_result.day, negative_day);
        assert_eq!(negative_result.time, negative_time);
        assert_eq!(negative_result.month, negative_month);
    }

    #[test]
    fn test_money_from_sql() {
        let positive_cash_value: i64 = 123;
        let mut positive_raw: Vec<u8> = Vec::new();
        positive_raw.extend_from_slice(&positive_cash_value.to_be_bytes());

        let positive_result = MoneyFromSql::from_sql(&Type::MONEY, positive_raw.as_slice())
            .expect("Failed to run FromSql");
        assert_eq!(positive_result.cash_value, positive_cash_value);

        let negative_cash_value: i64 = -123;
        let mut negative_raw: Vec<u8> = Vec::new();
        negative_raw.extend_from_slice(&negative_cash_value.to_be_bytes());

        let negative_result = MoneyFromSql::from_sql(&Type::MONEY, negative_raw.as_slice())
            .expect("Failed to run FromSql");
        assert_eq!(negative_result.cash_value, negative_cash_value);
    }

    #[test]
    fn test_chrono_naive_time_to_time64nanosecond() {
        let chrono_naive_vec = vec![
            NaiveTime::from_hms_opt(10, 30, 00).unwrap_or_default(),
            NaiveTime::from_hms_opt(10, 45, 15).unwrap_or_default(),
        ];

        let time_array: Time64NanosecondArray = vec![
            (10 * 3600 + 30 * 60) * 1_000_000_000,
            (10 * 3600 + 45 * 60 + 15) * 1_000_000_000,
        ]
        .into();

        let mut builder = Time64NanosecondBuilder::new();
        for time in chrono_naive_vec {
            let timestamp: i64 = i64::from(time.num_seconds_from_midnight()) * 1_000_000_000
                + i64::from(time.nanosecond());
            builder.append_value(timestamp);
        }
        let converted_result = builder.finish();
        assert_eq!(converted_result, time_array);
    }

    #[test]
    fn test_geometry_from_sql() {
        let positive_geometry = Geometry::from(point! { x: 181.2, y: 51.79 })
            .to_wkb(CoordDimensions::xy())
            .unwrap();
        let mut positive_raw: Vec<u8> = Vec::new();
        positive_raw.extend_from_slice(&positive_geometry);

        let positive_result = GeometryFromSql::from_sql(
            &Type::new(
                "geometry".to_owned(),
                16462,
                Kind::Simple,
                "public".to_owned(),
            ),
            positive_raw.as_slice(),
        )
        .expect("Failed to run FromSql");
        assert_eq!(positive_result.wkb, positive_geometry);

        let positive_geometry = Geometry::from(polygon![
            (x: -111., y: 45.),
            (x: -111., y: 41.),
            (x: -104., y: 41.),
            (x: -104., y: 45.),
        ])
        .to_wkb(CoordDimensions::xy())
        .unwrap();
        let mut positive_raw: Vec<u8> = Vec::new();
        positive_raw.extend_from_slice(&positive_geometry);

        let positive_result = GeometryFromSql::from_sql(
            &Type::new(
                "geometry".to_owned(),
                16462,
                Kind::Simple,
                "public".to_owned(),
            ),
            positive_raw.as_slice(),
        )
        .expect("Failed to run FromSql");
        assert_eq!(positive_result.wkb, positive_geometry);
    }

    #[test]
    fn test_jsonb_raw_string_from_sql() {
        // JSONB happy path: version byte 0x01 is stripped
        let json = r#"{"key":"value"}"#;
        let mut jsonb_raw: Vec<u8> = vec![0x01];
        jsonb_raw.extend_from_slice(json.as_bytes());
        let result = JsonbRawString::from_sql(&Type::JSONB, &jsonb_raw)
            .expect("Failed to run FromSql for JSONB");
        assert_eq!(result.0, json);

        // JSON happy path: bytes returned as-is (no version byte)
        let json_raw = json.as_bytes();
        let result = JsonbRawString::from_sql(&Type::JSON, json_raw)
            .expect("Failed to run FromSql for JSON");
        assert_eq!(result.0, json);

        // JSONB wrong version byte → error
        let err = JsonbRawString::from_sql(&Type::JSONB, &[0x02, b'{', b'}'])
            .expect_err("Expected error for wrong JSONB version");
        assert!(
            err.to_string()
                .contains("unsupported JSONB encoding version"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_decode_json_list_of_struct_user_shape() {
        let string_array = StringArray::from(vec![
            Some(
                r#"[{"id":"u1","email":"test@doss-sql.test","first_name":"Test","last_name":"User"}]"#,
            ),
            Some("[]"),
            None,
        ]);

        let list_item_field = Arc::new(Field::new(
            "item",
            DataType::Struct(
                vec![
                    Field::new("id", DataType::Utf8, true),
                    Field::new("email", DataType::Utf8, true),
                    Field::new("first_name", DataType::Utf8, true),
                    Field::new("last_name", DataType::Utf8, true),
                ]
                .into(),
            ),
            true,
        ));

        let array =
            decode_json_list_of_struct(&string_array, &list_item_field).expect("cast succeeds");
        let list = array
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("array should be ListArray");

        assert_eq!(list.len(), 3);
        assert!(!list.is_null(0));
        assert_eq!(list.value_length(0), 1);
        assert!(!list.is_null(1));
        assert_eq!(list.value_length(1), 0);
        assert!(list.is_null(2));

        let values = list.value(0);
        let struct_values = values
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("list values should be StructArray");
        let ids = struct_values
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("id should be Utf8");
        assert_eq!(ids.value(0), "u1");
    }

    #[test]
    fn test_decode_json_list_of_struct_lookup_value_float() {
        let string_array = StringArray::from(vec![Some(r#"[{"id":"0001","value":30.0}]"#)]);

        let list_item_field = Arc::new(Field::new(
            "item",
            DataType::Struct(
                vec![
                    Field::new("id", DataType::Utf8, true),
                    Field::new("value", DataType::Float64, true),
                ]
                .into(),
            ),
            true,
        ));

        let array =
            decode_json_list_of_struct(&string_array, &list_item_field).expect("cast succeeds");
        let list = array
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("array should be ListArray");
        assert_eq!(list.value_length(0), 1);

        let values = list.value(0);
        let struct_values = values
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("list values should be StructArray");
        let float_values = struct_values
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .expect("value should be Float64");
        assert_eq!(float_values.value(0), 30.0);
    }

    #[test]
    fn test_decode_json_list_of_struct_invalid_json_errors() {
        let string_array = StringArray::from(vec![Some("not-json")]);

        let list_item_field = Arc::new(Field::new(
            "item",
            DataType::Struct(vec![Field::new("id", DataType::Utf8, true)].into()),
            true,
        ));

        let error = decode_json_list_of_struct(&string_array, &list_item_field)
            .expect_err("malformed json should error");
        assert!(error.to_string().contains("Failed to decode value"));
    }

    #[test]
    fn test_decode_json_list_of_struct_all_null_fast_path() {
        let string_array = StringArray::from(vec![None::<&str>, None, None]);

        let list_item_field = Arc::new(Field::new(
            "item",
            DataType::Struct(vec![Field::new("id", DataType::Utf8, true)].into()),
            true,
        ));

        let array =
            decode_json_list_of_struct(&string_array, &list_item_field).expect("cast succeeds");
        let list = array
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("array should be ListArray");

        assert_eq!(list.len(), 3);
        assert_eq!(list.null_count(), 3);
        assert!(list.is_null(0));
        assert!(list.is_null(1));
        assert!(list.is_null(2));
    }

    /// Regression guard: the batch NDJSON decode strategy relies on `arrow_json`
    /// treating the JSON literal `null` as a null List entry for nullable List
    /// fields. This test asserts that contract so any future arrow-json upgrade
    /// that changes the behaviour is caught immediately.
    #[test]
    fn test_decode_json_list_of_struct_null_semantics() {
        let string_array = StringArray::from(vec![
            Some(r#"[{"id":"a","value":1.0}]"#),
            None,
            Some("[]"),
            Some(r#"[{"id":"b","value":2.0}]"#),
        ]);

        let list_item_field = Arc::new(Field::new(
            "item",
            DataType::Struct(
                vec![
                    Field::new("id", DataType::Utf8, true),
                    Field::new("value", DataType::Float64, true),
                ]
                .into(),
            ),
            true,
        ));

        let array =
            decode_json_list_of_struct(&string_array, &list_item_field).expect("decode succeeds");
        let list = array
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("array should be ListArray");

        assert_eq!(list.len(), 4);

        // row 0: non-null, length 1
        assert!(!list.is_null(0));
        assert_eq!(list.value_length(0), 1);

        // row 1: NULL (is_null == true)
        assert!(list.is_null(1));

        // row 2: non-null, length 0 (empty list, not null)
        assert!(!list.is_null(2));
        assert_eq!(list.value_length(2), 0);

        // row 3: non-null, length 1
        assert!(!list.is_null(3));
        assert_eq!(list.value_length(3), 1);

        // Verify struct contents of row 3
        let values = list.value(3);
        let struct_values = values
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("list values should be StructArray");
        let ids = struct_values
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("id should be Utf8");
        assert_eq!(ids.value(0), "b");
        let floats = struct_values
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .expect("value should be Float64");
        assert_eq!(floats.value(0), 2.0);
    }

    #[test]
    fn test_projected_list_struct_field_matches_by_name() {
        let other_field = Field::new("other", DataType::Int32, true);
        let payload_field = Field::new(
            "payload",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(vec![Field::new("email", DataType::Utf8, true)].into()),
                true,
            ))),
            true,
        );

        let schema = Arc::new(Schema::new(vec![other_field, payload_field]));
        let projected_schema = Some(schema);

        // Name match succeeds regardless of positional index.
        let resolved = projected_list_struct_field(&projected_schema, "payload", &Type::JSONB)
            .expect("field should resolve from projected schema");
        assert_eq!(resolved.name(), "payload");

        let DataType::List(item_field) = resolved.data_type() else {
            panic!("resolved field should be list");
        };
        let DataType::Struct(fields) = item_field.data_type() else {
            panic!("resolved list item should be struct");
        };
        assert_eq!(fields[0].name(), "email");

        // Name miss returns None — no positional fallback.
        assert!(
            projected_list_struct_field(&projected_schema, "no_such_column", &Type::JSONB)
                .is_none()
        );
    }

    // ── TBD-39 P02/P03/P04 ────────────────────────────────────────────────
    //
    // Rustrino's release profile is `panic = "abort"`: any panic on the
    // Postgres decode path kills the whole process, not just the query. These
    // three shapes used to panic (a NULL composite column, a composite child
    // type with no decoder, >128 distinct enum labels in one batch). They must
    // now be a correct value or a plain error.

    fn pg_composite(fields: &[(&str, Type)]) -> Type {
        Type::new(
            "test_composite".to_string(),
            999_001,
            Kind::Composite(
                fields
                    .iter()
                    .map(|(name, ty)| {
                        tokio_postgres::types::Field::new((*name).to_string(), ty.clone())
                    })
                    .collect(),
            ),
            "public".to_string(),
        )
    }

    fn composite_fields(ty: &Type) -> &[tokio_postgres::types::Field] {
        match ty.kind() {
            Kind::Composite(fields) => fields,
            other => panic!("not a composite: {other:?}"),
        }
    }

    fn struct_builder_for(composite: &Type) -> StructBuilder {
        let data_type = map_column_type_to_data_type(composite, "c")
            .expect("composite maps")
            .expect("composite maps to a struct");
        *map_data_type_to_array_builder(&data_type)
            .into_box_any()
            .downcast::<StructBuilder>()
            .expect("DataType::Struct builds a StructBuilder")
    }

    /// Binary `record` wire format: i32 field count, then per field
    /// (i32 type oid, i32 byte length or -1 for NULL, the bytes).
    fn encode_record(fields: &[(u32, Option<Vec<u8>>)]) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&i32::try_from(fields.len()).expect("len").to_be_bytes());
        for (oid, value) in fields {
            buf.extend_from_slice(&oid.to_be_bytes());
            match value {
                Some(bytes) => {
                    buf.extend_from_slice(&i32::try_from(bytes.len()).expect("len").to_be_bytes());
                    buf.extend_from_slice(bytes);
                }
                None => buf.extend_from_slice(&(-1_i32).to_be_bytes()),
            }
        }
        buf
    }

    #[test]
    fn composite_null_keeps_child_builders_aligned() {
        let ty = pg_composite(&[("x", Type::INT4), ("y", Type::TEXT)]);
        let fields = composite_fields(&ty);
        let mut builder = struct_builder_for(&ty);

        // Row 0: SQL NULL composite.
        append_composite_row(&mut builder, "c", fields, None).expect("NULL composite");

        // Row 1: a real value, so the same batch also proves the normal path.
        let body = encode_record(&[
            (Type::INT4.oid(), Some(7_i32.to_be_bytes().to_vec())),
            (Type::TEXT.oid(), Some(b"abc".to_vec())),
        ]);
        let value = CompositeType::from_sql(&ty, &body).expect("decode record");
        append_composite_row(&mut builder, "c", fields, Some(&value)).expect("composite row");

        // Before the fix the NULL row appended nothing to the child builders
        // and this call panicked: "StructBuilder ... are of unequal lengths".
        let array = builder.finish();
        assert_eq!(array.len(), 2);
        assert!(array.is_null(0));
        assert!(array.is_valid(1));

        let x = array
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("x is Int32");
        assert!(x.is_null(0));
        assert_eq!(x.value(1), 7);

        let y = array
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("y is Utf8");
        assert!(y.is_null(0));
        assert_eq!(y.value(1), "abc");
    }

    #[test]
    fn composite_child_without_decoder_is_an_error_not_a_panic() {
        let ty = pg_composite(&[("created", Type::DATE)]);
        let fields = composite_fields(&ty);
        let mut builder = struct_builder_for(&ty);

        let body = encode_record(&[(Type::DATE.oid(), Some(0_i32.to_be_bytes().to_vec()))]);
        let value = CompositeType::from_sql(&ty, &body).expect("decode record");

        // Before the fix: `unimplemented!("Unsupported field type Date32")`.
        let err = append_composite_row(&mut builder, "c", fields, Some(&value))
            .expect_err("a date child has no decoder yet");
        let msg = err.to_string();
        assert!(
            msg.contains("c.created") && msg.contains("Date32"),
            "error should name the column.child and the type: {msg}"
        );
    }

    #[test]
    fn enum_dictionary_key_overflow_is_an_error_not_a_panic() {
        let mut builder = StringDictionaryBuilder::<Int8Type>::new();

        // Int8 keys index 128 distinct labels (0..=127); repeats need no key.
        for i in 0..128 {
            append_enum_value(&mut builder, "status", Some(format!("label_{i}")))
                .expect("within the key range");
        }
        append_enum_value(&mut builder, "status", Some("label_0".to_string()))
            .expect("a repeated label allocates no new key");
        append_enum_value(&mut builder, "status", None).expect("NULL");

        // Before the fix the 129th distinct label panicked inside
        // `append_value` ("dictionary key overflow").
        let err = append_enum_value(&mut builder, "status", Some("label_128".to_string()))
            .expect_err("129th distinct label overflows an Int8 key");
        assert!(err.to_string().contains("status"), "{err}");
    }

    /// Every built-in type the schema mapper accepts must have an array
    /// builder, and as a composite child must either decode or fail cleanly
    /// (a SQL NULL composite exercises the builder lookup for each one).
    #[test]
    fn mapped_builtin_types_never_panic_in_builder_or_composite_paths() {
        let mut panicked = Vec::new();
        let mut checked = 0_usize;
        for oid in 0..=30_000_u32 {
            let Some(ty) = Type::from_oid(oid) else {
                continue;
            };
            let Ok(Some(data_type)) = map_column_type_to_data_type(&ty, "c") else {
                continue;
            };
            checked += 1;

            if std::panic::catch_unwind(|| map_data_type_to_array_builder(&data_type)).is_err() {
                panicked.push(format!("builder for {ty} ({data_type:?})"));
                continue;
            }

            let composite = pg_composite(&[("f", ty.clone())]);
            let fields = composite_fields(&composite);
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let mut builder = struct_builder_for(&composite);
                if append_composite_row(&mut builder, "c", fields, None).is_ok() {
                    let _ = builder.finish();
                }
            }));
            if outcome.is_err() {
                panicked.push(format!("composite child {ty} ({data_type:?})"));
            }
        }
        assert!(checked > 20, "sweep looks vacuous: only {checked} types");
        assert!(panicked.is_empty(), "{panicked:#?}");
    }

    // ── Patch 10 (P07): NULL elements inside one-dimensional arrays ────────

    /// One-dimensional array in `array_send` format.
    fn array_send(element_oid: u32, elements: &[Option<Vec<u8>>]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&1_i32.to_be_bytes()); // ndim
        out.extend_from_slice(&i32::from(elements.iter().any(Option::is_none)).to_be_bytes());
        out.extend_from_slice(&element_oid.to_be_bytes());
        out.extend_from_slice(&i32::try_from(elements.len()).expect("len").to_be_bytes());
        out.extend_from_slice(&1_i32.to_be_bytes()); // lower bound
        for element in elements {
            match element {
                Some(bytes) => {
                    out.extend_from_slice(&i32::try_from(bytes.len()).expect("len").to_be_bytes());
                    out.extend_from_slice(bytes);
                }
                None => out.extend_from_slice(&(-1_i32).to_be_bytes()),
            }
        }
        out
    }

    /// Adapter: decodes one array cell into the type the array arms use and
    /// appends it with their helper, then appends a SQL NULL array. (Before
    /// the fix the arms decoded `Option<Vec<T>>` and appended `v.map(Some)`.)
    fn array_cell_to_list<T, B>(
        array_type: &Type,
        raw: &[u8],
        values: B,
    ) -> std::result::Result<ListArray, String>
    where
        T: for<'a> FromSql<'a>,
        B: ArrayBuilder + Extend<Option<T>>,
    {
        let cell = ArrayCell::<T>::from_sql_nullable(array_type, Some(raw)).map_err(|e| e.to_string())?;
        let mut builder = ListBuilder::new(values);
        append_list_cell(&mut builder, cell);
        append_list_cell::<B, T>(&mut builder, None);
        Ok(builder.finish())
    }

    /// `{first, NULL, last}` must decode to a list with a null middle item
    /// (it used to fail the whole query), followed by the NULL array row.
    fn check_null_element<T, B>(
        array_type: Type,
        first: Vec<u8>,
        last: Vec<u8>,
        values: B,
        expected: &dyn Array,
    ) where
        T: for<'a> FromSql<'a>,
        B: ArrayBuilder + Extend<Option<T>>,
    {
        let Kind::Array(element) = array_type.kind() else {
            panic!("{array_type} is not an array type");
        };
        let raw = array_send(element.oid(), &[Some(first), None, Some(last)]);
        let list = array_cell_to_list::<T, B>(&array_type, &raw, values)
            .unwrap_or_else(|e| panic!("{array_type}: {e}"));
        assert_eq!(list.len(), 2, "{array_type}");
        assert!(list.is_valid(0) && list.is_null(1), "{array_type}");
        assert_eq!(list.value(0).to_data(), expected.to_data(), "{array_type}");
    }

    #[test]
    fn int2_array_with_null_element() {
        check_null_element::<i16, _>(
            Type::INT2_ARRAY,
            7_i16.to_be_bytes().to_vec(),
            (-9_i16).to_be_bytes().to_vec(),
            Int16Builder::new(),
            &Int16Array::from(vec![Some(7), None, Some(-9)]),
        );
    }

    #[test]
    fn int4_array_with_null_element() {
        check_null_element::<i32, _>(
            Type::INT4_ARRAY,
            1_i32.to_be_bytes().to_vec(),
            3_i32.to_be_bytes().to_vec(),
            Int32Builder::new(),
            &Int32Array::from(vec![Some(1), None, Some(3)]),
        );
    }

    #[test]
    fn int8_array_with_null_element() {
        check_null_element::<i64, _>(
            Type::INT8_ARRAY,
            i64::MAX.to_be_bytes().to_vec(),
            (-1_i64).to_be_bytes().to_vec(),
            Int64Builder::new(),
            &Int64Array::from(vec![Some(i64::MAX), None, Some(-1)]),
        );
    }

    #[test]
    fn oid_array_with_null_element() {
        check_null_element::<u32, _>(
            Type::OID_ARRAY,
            26_u32.to_be_bytes().to_vec(),
            u32::MAX.to_be_bytes().to_vec(),
            UInt32Builder::new(),
            &UInt32Array::from(vec![Some(26), None, Some(u32::MAX)]),
        );
    }

    #[test]
    fn float4_array_with_null_element() {
        check_null_element::<f32, _>(
            Type::FLOAT4_ARRAY,
            1.5_f32.to_be_bytes().to_vec(),
            (-2.0_f32).to_be_bytes().to_vec(),
            Float32Builder::new(),
            &Float32Array::from(vec![Some(1.5), None, Some(-2.0)]),
        );
    }

    #[test]
    fn float8_array_with_null_element() {
        check_null_element::<f64, _>(
            Type::FLOAT8_ARRAY,
            1.5_f64.to_be_bytes().to_vec(),
            (-2.0_f64).to_be_bytes().to_vec(),
            Float64Builder::new(),
            &Float64Array::from(vec![Some(1.5), None, Some(-2.0)]),
        );
    }

    #[test]
    fn text_array_with_null_element() {
        check_null_element::<String, _>(
            Type::TEXT_ARRAY,
            b"a".to_vec(),
            "ı日".as_bytes().to_vec(),
            StringBuilder::new(),
            &StringArray::from(vec![Some("a"), None, Some("ı日")]),
        );
    }

    #[test]
    fn bool_array_with_null_element() {
        check_null_element::<bool, _>(
            Type::BOOL_ARRAY,
            vec![1],
            vec![0],
            BooleanBuilder::new(),
            &BooleanArray::from(vec![Some(true), None, Some(false)]),
        );
    }

    #[test]
    fn bytea_array_with_null_element() {
        check_null_element::<Vec<u8>, _>(
            Type::BYTEA_ARRAY,
            vec![0xde, 0xad],
            Vec::new(),
            BinaryBuilder::new(),
            &BinaryArray::from(vec![Some(&[0xde_u8, 0xad][..]), None, Some(&[][..])]),
        );
    }

    #[test]
    fn geometry_array_with_null_element() {
        let geometry = Type::new("geometry".to_owned(), 16462, Kind::Simple, "public".to_owned());
        let array_type = Type::new(
            "_geometry".to_owned(),
            16467,
            Kind::Array(geometry.clone()),
            "public".to_owned(),
        );
        let raw = array_send(geometry.oid(), &[Some(vec![1, 2, 3]), None]);
        let cell = ArrayCell::<GeometryFromSql>::from_sql_nullable(&array_type, Some(&raw))
            .map_err(|e| e.to_string());
        let wkb = cell
            .expect("decodes")
            .map(|items| items.into_iter().map(|item| item.map(|g| g.wkb)).collect::<Vec<_>>());
        let mut builder = ListBuilder::new(BinaryBuilder::new());
        append_list_cell(&mut builder, wkb);
        let list = builder.finish();
        assert_eq!(
            list.value(0).to_data(),
            BinaryArray::from(vec![Some(&[1_u8, 2, 3][..]), None]).to_data()
        );
    }
}
