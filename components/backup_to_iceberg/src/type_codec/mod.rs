// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! TiDB column metadata and decoded vectors to canonical Arrow conversion.
//!
//! | TiDB type(s) | Canonical Arrow type |
//! | --- | --- |
//! | signed `TINYINT`, `SMALLINT`, `MEDIUMINT`/`INT`, `BIGINT` | `Int8`, `Int16`, `Int32`, `Int64` |
//! | unsigned integer families | `UInt8`, `UInt16`, `UInt32`, `UInt64` |
//! | `YEAR` | `UInt16` |
//! | `FLOAT`, `DOUBLE` | `Float32`, `Float64` |
//! | `DECIMAL(p, s)` | `Decimal128` through precision 38, otherwise `Decimal256` |
//! | `DATE` | `Date32` |
//! | `DATETIME`, `TIMESTAMP` | microsecond timestamp without timezone, or with UTC |
//! | `TIME`/`DURATION` | `Duration(Nanosecond)` |
//! | `BIT(1)`, `BIT(n > 1)` | `Boolean`, `FixedSizeBinary(ceil(n / 8))` |
//! | text and binary string families | Arrow UTF-8 and binary families |
//! | `ENUM` | `Dictionary(UInt16, Utf8)` |
//! | `JSON` | marked UTF-8 JSON |
//! | `VECTOR FLOAT32(n)` | `FixedSizeList<Float32, n>` |
//! | `NEWDATE`, `SET`, `GEOMETRY` | rejected because the batch executor cannot decode them |

use std::{collections::HashMap, sync::Arc};

use arrow_array::{
    ArrayRef,
    builder::ArrayBuilder,
    types::{
        Date32Type, DurationNanosecondType as DurationNsType, Float32Type, Float64Type, Int8Type,
        Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    },
};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, FieldRef};
use tidb_query_datatype::{
    Charset, Collation, EvalType, FieldTypeAccessor, FieldTypeFlag, FieldTypeTp,
    codec::data_type::VectorValue,
};

use self::{
    null::NullKernel,
    primitive::{DateValue, DurationValue, IntegerValue, RealValue, column as primitive_column},
};
use crate::{Result, error::ParquetTypeConversionError, schema::ColumnInfo as TiDbColumnInfo};

mod bit;
mod bytes;
mod enumeration;
mod json;
mod null;
mod primitive;
mod source;
mod vector;

pub(crate) const TIDB_BIT_WIDTH_META_KEY: &str = "tidb.bit_width";
pub(crate) const TIDB_ENUM_VALUES_META_KEY: &str = "tidb.enum_values";
pub(crate) const TIDB_LOGICAL_TYPE_META_KEY: &str = "tidb.logical_type";

pub(crate) type NewCodec = Arc<dyn Fn(usize) -> Box<dyn DynColumnCodec> + Send + Sync>;
type CompiledColumn = (FieldRef, NewCodec);

#[derive(Clone, Copy)]
struct ColumnMeta<'a> {
    info: &'a TiDbColumnInfo,
    field_type: &'a tipb::ColumnInfo,
}

impl<'a> ColumnMeta<'a> {
    fn name(self) -> &'a str {
        &self.info.name.o
    }

    fn nullable(self) -> bool {
        !self.field_type.flag().contains(FieldTypeFlag::NOT_NULL)
    }
}

/// Compile one TiDB column into its canonical Arrow field and codec factory.
pub(crate) fn compile_arrow_column(
    info: &TiDbColumnInfo,
    field_type: &tipb::ColumnInfo,
    datetime_as_string: bool,
) -> Result<CompiledColumn> {
    let c = ColumnMeta { info, field_type };
    match field_type.tp() {
        FieldTypeTp::Tiny if field_type.is_unsigned() => {
            Ok(primitive_column::<UInt8Type, _>(c, IntegerValue))
        }
        FieldTypeTp::Tiny => Ok(primitive_column::<Int8Type, _>(c, IntegerValue)),
        FieldTypeTp::Short if field_type.is_unsigned() => {
            Ok(primitive_column::<UInt16Type, _>(c, IntegerValue))
        }
        FieldTypeTp::Short => Ok(primitive_column::<Int16Type, _>(c, IntegerValue)),
        FieldTypeTp::Int24 | FieldTypeTp::Long if field_type.is_unsigned() => {
            Ok(primitive_column::<UInt32Type, _>(c, IntegerValue))
        }
        FieldTypeTp::Int24 | FieldTypeTp::Long => {
            Ok(primitive_column::<Int32Type, _>(c, IntegerValue))
        }
        FieldTypeTp::LongLong if field_type.is_unsigned() => {
            Ok(primitive_column::<UInt64Type, _>(c, IntegerValue))
        }
        FieldTypeTp::LongLong => Ok(primitive_column::<Int64Type, _>(c, IntegerValue)),
        FieldTypeTp::Year => Ok(primitive_column::<UInt16Type, _>(c, IntegerValue)),
        FieldTypeTp::Float => Ok(primitive_column::<Float32Type, _>(c, RealValue)),
        FieldTypeTp::Double => Ok(primitive_column::<Float64Type, _>(c, RealValue)),
        FieldTypeTp::Null => Ok(plain_column(c, NullKernel)),
        FieldTypeTp::Date | FieldTypeTp::DateTime | FieldTypeTp::Timestamp
            if datetime_as_string =>
        {
            Ok(plain_column(c, primitive::DateTimeText))
        }
        FieldTypeTp::Date => Ok(primitive_column::<Date32Type, _>(c, DateValue)),
        FieldTypeTp::NewDate => undecodable_column(c),
        FieldTypeTp::DateTime => Ok(primitive::timestamp(c, None)),
        FieldTypeTp::Timestamp => Ok(primitive::timestamp(c, Some("UTC".into()))),
        FieldTypeTp::Duration => Ok(primitive_column::<DurationNsType, _>(c, DurationValue)),
        FieldTypeTp::Bit => bit::column(c),
        FieldTypeTp::NewDecimal => primitive::decimal(c),
        FieldTypeTp::VarChar => bytes::column(c),
        FieldTypeTp::VarString => bytes::column(c),
        FieldTypeTp::String => bytes::column(c),
        FieldTypeTp::TinyBlob => bytes::column(c),
        FieldTypeTp::MediumBlob => bytes::column(c),
        FieldTypeTp::LongBlob => bytes::column(c),
        FieldTypeTp::Blob => bytes::column(c),
        FieldTypeTp::Enum => enumeration::column(c),
        FieldTypeTp::Set => undecodable_column(c),
        FieldTypeTp::Json => json::column(c),
        FieldTypeTp::Geometry => undecodable_column(c),
        FieldTypeTp::TiDbVectorFloat32 => vector::column(c),
        FieldTypeTp::Unspecified => Err(unsupported_tidb_type(c.name(), field_type.tp())),
    }
}

trait ArrowKernel: Send + Sync + 'static {
    type Source: source::TiDbSource;
    type Builder: ArrayBuilder;

    fn data_type(&self) -> ArrowDataType;
    fn new_builder(&self, capacity: usize) -> Self::Builder;
    fn append_value(
        &self,
        builder: &mut Self::Builder,
        value: <Self::Source as source::TiDbSource>::Item<'_>,
        column_name: &str,
    ) -> Result<()>;
    fn append_null(&self, builder: &mut Self::Builder);
}

struct ColumnCodec<K: ArrowKernel> {
    field: FieldRef,
    kernel: Arc<K>,
    builder: K::Builder,
}

pub(crate) trait DynColumnCodec: Send {
    fn append(&mut self, rows: &[usize], values: &VectorValue) -> Result<()>;
    fn finish(&mut self) -> ArrayRef;
}

impl<K: ArrowKernel> DynColumnCodec for ColumnCodec<K> {
    fn append(&mut self, rows: &[usize], values: &VectorValue) -> Result<()> {
        let column_name = self.field.name();
        let values = <K::Source as source::TiDbSource>::project(values, column_name)?;
        for &row in rows {
            match <K::Source as source::TiDbSource>::value_at(values, row) {
                Some(value) => self
                    .kernel
                    .append_value(&mut self.builder, value, column_name)?,
                None if self.field.is_nullable() => self.kernel.append_null(&mut self.builder),
                None => return Err(required_field_null(column_name)),
            }
        }
        Ok(())
    }

    fn finish(&mut self) -> ArrayRef {
        self.builder.finish()
    }
}

fn column_with_metadata<K: ArrowKernel>(
    c: ColumnMeta<'_>,
    metadata: HashMap<String, String>,
    kernel: K,
) -> CompiledColumn {
    let kernel = Arc::new(kernel);
    let field = Arc::new(
        ArrowField::new(c.name(), kernel.data_type(), c.nullable()).with_metadata(metadata),
    );
    let codec_field = field.clone();
    let new_codec: NewCodec = Arc::new(move |capacity| {
        let builder = kernel.new_builder(capacity);
        Box::new(ColumnCodec {
            field: codec_field.clone(),
            kernel: kernel.clone(),
            builder,
        })
    });
    (field, new_codec)
}

fn plain_column<K: ArrowKernel>(c: ColumnMeta<'_>, kernel: K) -> CompiledColumn {
    column_with_metadata(c, HashMap::new(), kernel)
}

fn required_field_null(column_name: &str) -> crate::Error {
    ParquetTypeConversionError::RequiredFieldNull {
        column_name: column_name.to_owned(),
    }
    .into()
}

fn invalid<T>(message: impl std::fmt::Display) -> Result<T> {
    Err(raw_error(message))
}

fn raw_error(message: impl std::fmt::Display) -> crate::Error {
    anyhow::anyhow!("{message}")
}

fn column_charset(c: ColumnMeta<'_>) -> Result<Charset> {
    if !c.info.field_type.charset.is_empty() {
        return Charset::from_name(&c.info.field_type.charset).map_err(|err| {
            raw_error(format_args!(
                "column {} has invalid TiDB charset {}: {err}",
                c.name(),
                c.info.field_type.charset
            ))
        });
    }

    Ok(
        match c.field_type.collation().unwrap_or(Collation::Utf8Mb4Bin) {
            Collation::Binary => Charset::Binary,
            Collation::Latin1Bin => Charset::Latin1,
            Collation::GbkBin | Collation::GbkChineseCi => Charset::Gbk,
            Collation::Gb18030Bin | Collation::Gb18030ChineseCi => Charset::Gb18030,
            _ => Charset::Utf8Mb4,
        },
    )
}

fn required_positive_i32(column: &str, description: &str, value: isize) -> Result<i32> {
    if value <= 0 {
        return invalid(format_args!(
            "column {column} has invalid {description} {value}"
        ));
    }
    i32::try_from(value).map_err(|_| {
        raw_error(format_args!(
            "column {column} {description} {value} exceeds Arrow i32 limit"
        ))
    })
}

fn undecodable_column(c: ColumnMeta<'_>) -> Result<CompiledColumn> {
    let source_type = c.field_type.tp();
    let err = EvalType::try_from(source_type)
        .expect_err("undecodable column helper only handles unsupported executor types");
    invalid(format_args!(
        "column {} has TiDB type {source_type:?}, which tidb_query executors cannot decode for Arrow export: {err}",
        c.name()
    ))
}

fn unsupported_tidb_type(column: &str, tp: FieldTypeTp) -> crate::Error {
    raw_error(format_args!(
        "column {column} has unsupported TiDB type {tp:?} for Arrow export"
    ))
}

fn invalid_text_error(column: &str, reason: impl std::fmt::Display) -> crate::Error {
    raw_error(format_args!(
        "column {column} contains invalid text: {reason}"
    ))
}

fn arrow_builder_error(column: &str, error: arrow_schema::ArrowError) -> crate::Error {
    raw_error(format_args!(
        "failed to append Arrow value for column {column}: {error}"
    ))
}
