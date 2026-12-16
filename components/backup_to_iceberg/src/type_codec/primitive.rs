// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{fmt::Write, marker::PhantomData, sync::Arc};

use arrow_array::{
    builder::{PrimitiveBuilder, StringBuilder},
    types::{
        ArrowPrimitiveType, Decimal128Type, Decimal256Type, Int8Type, Int16Type, Int32Type,
        Int64Type, TimestampMicrosecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    },
};
use arrow_buffer::i256;
use arrow_schema::{DataType as ArrowDataType, TimeUnit};
use chrono::NaiveDate;
use tidb_query_datatype::{
    FieldTypeAccessor,
    codec::{
        data_type::{DateTime, Duration, Int, Real},
        mysql::{Decimal, Res as DecimalRes},
    },
};

use super::{
    ArrowKernel, ColumnMeta, CompiledColumn, Result, invalid, plain_column, raw_error,
    source::{DateTimeSource, DecimalSource, DurationSource, IntSource, RealSource, TiDbSource},
};
use crate::error::{ArrowValueConversionError, ParquetTypeConversionError};

pub(super) trait PrimitiveValue<T: ArrowPrimitiveType>: Send + Sync + 'static {
    type Source: TiDbSource;

    fn convert(
        &self,
        value: <Self::Source as TiDbSource>::Item<'_>,
        column: &str,
    ) -> Result<T::Native>;
}

struct PrimitiveKernel<T: ArrowPrimitiveType, C> {
    data_type: ArrowDataType,
    convert: C,
    _target: PhantomData<fn() -> T>,
}

impl<T, C> ArrowKernel for PrimitiveKernel<T, C>
where
    T: ArrowPrimitiveType,
    C: PrimitiveValue<T>,
{
    type Source = C::Source;
    type Builder = PrimitiveBuilder<T>;

    fn data_type(&self) -> ArrowDataType {
        self.data_type.clone()
    }

    fn new_builder(&self, capacity: usize) -> Self::Builder {
        PrimitiveBuilder::with_capacity(capacity).with_data_type(self.data_type.clone())
    }

    fn append_value(
        &self,
        builder: &mut Self::Builder,
        value: <Self::Source as TiDbSource>::Item<'_>,
        column: &str,
    ) -> Result<()> {
        builder.append_value(self.convert.convert(value, column)?);
        Ok(())
    }

    fn append_null(&self, builder: &mut Self::Builder) {
        builder.append_null();
    }
}

pub(super) fn column<T, C>(c: ColumnMeta<'_>, convert: C) -> CompiledColumn
where
    T: ArrowPrimitiveType,
    C: PrimitiveValue<T>,
{
    configured_column(c, T::DATA_TYPE, convert)
}

fn configured_column<T, C>(
    c: ColumnMeta<'_>,
    data_type: ArrowDataType,
    convert: C,
) -> CompiledColumn
where
    T: ArrowPrimitiveType,
    C: PrimitiveValue<T>,
{
    plain_column(
        c,
        PrimitiveKernel {
            data_type,
            convert,
            _target: PhantomData,
        },
    )
}

trait IntegerArrowType: ArrowPrimitiveType {
    fn from_tidb(value: i64) -> Option<Self::Native>;
}

macro_rules! integer_arrow_types {
    ($($arrow:ty => $convert:expr),* $(,)?) => {
        $(
            impl IntegerArrowType for $arrow {
                fn from_tidb(value: i64) -> Option<Self::Native> {
                    ($convert)(value)
                }
            }
        )*
    };
}

integer_arrow_types! {
    Int8Type => |value| i8::try_from(value).ok(),
    Int16Type => |value| i16::try_from(value).ok(),
    Int32Type => |value| i32::try_from(value).ok(),
    Int64Type => Some,
    UInt8Type => |value| u8::try_from(value as u64).ok(),
    UInt16Type => |value| u16::try_from(value as u64).ok(),
    UInt32Type => |value| u32::try_from(value as u64).ok(),
    UInt64Type => |value| Some(value as u64),
}

pub(super) struct IntegerValue;

impl<T: IntegerArrowType> PrimitiveValue<T> for IntegerValue {
    type Source = IntSource;

    fn convert(&self, value: &Int, column: &str) -> Result<T::Native> {
        T::from_tidb(*value).ok_or_else(|| {
            raw_error(format_args!(
                "column {column} integer value {value} is out of range for {}",
                T::DATA_TYPE
            ))
        })
    }
}

pub(super) struct RealValue;

impl PrimitiveValue<arrow_array::types::Float32Type> for RealValue {
    type Source = RealSource;

    fn convert(&self, value: &Real, _: &str) -> Result<f32> {
        Ok((*value).into_inner() as f32)
    }
}

impl PrimitiveValue<arrow_array::types::Float64Type> for RealValue {
    type Source = RealSource;

    fn convert(&self, value: &Real, _: &str) -> Result<f64> {
        Ok((*value).into_inner())
    }
}

pub(super) struct DateTimeText;

impl ArrowKernel for DateTimeText {
    type Source = DateTimeSource;
    type Builder = StringBuilder;

    fn data_type(&self) -> ArrowDataType {
        ArrowDataType::Utf8
    }

    fn new_builder(&self, capacity: usize) -> Self::Builder {
        StringBuilder::with_capacity(capacity, capacity * 26)
    }

    fn append_value(&self, builder: &mut Self::Builder, value: &DateTime, _: &str) -> Result<()> {
        // Display uses TiDB's field precision and preserves zero date components.
        write!(builder, "{value}")?;
        builder.append_value("");
        Ok(())
    }

    fn append_null(&self, builder: &mut Self::Builder) {
        builder.append_null();
    }
}

pub(super) struct DateValue;

impl PrimitiveValue<arrow_array::types::Date32Type> for DateValue {
    type Source = DateTimeSource;

    fn convert(&self, value: &DateTime, column: &str) -> Result<i32> {
        date_days_since_epoch(*value).map_err(|err| value_conversion_error(column, err))
    }
}

struct DateTimeValue;

impl PrimitiveValue<TimestampMicrosecondType> for DateTimeValue {
    type Source = DateTimeSource;

    fn convert(&self, value: &DateTime, column: &str) -> Result<i64> {
        datetime_micros(*value).map_err(|err| value_conversion_error(column, err))
    }
}

pub(super) fn timestamp(c: ColumnMeta<'_>, timezone: Option<Arc<str>>) -> CompiledColumn {
    configured_column::<TimestampMicrosecondType, _>(
        c,
        ArrowDataType::Timestamp(TimeUnit::Microsecond, timezone),
        DateTimeValue,
    )
}

pub(super) struct DurationValue;

impl PrimitiveValue<arrow_array::types::DurationNanosecondType> for DurationValue {
    type Source = DurationSource;

    fn convert(&self, value: &Duration, _: &str) -> Result<i64> {
        Ok(value.to_nanos())
    }
}

#[derive(Clone, Copy)]
struct DecimalValue {
    precision: u32,
    scale: u32,
}

impl PrimitiveValue<Decimal128Type> for DecimalValue {
    type Source = DecimalSource;

    fn convert(&self, value: &Decimal, column: &str) -> Result<i128> {
        decimal_unscaled_i128(value, self.precision, self.scale)
            .map_err(|err| value_conversion_error(column, err))
    }
}

impl PrimitiveValue<Decimal256Type> for DecimalValue {
    type Source = DecimalSource;

    fn convert(&self, value: &Decimal, column: &str) -> Result<i256> {
        decimal_unscaled_i256(value, self.precision, self.scale)
            .map_err(|err| value_conversion_error(column, err))
    }
}

pub(super) fn decimal(c: ColumnMeta<'_>) -> Result<CompiledColumn> {
    let precision = c.field_type.flen();
    let scale = c.field_type.decimal();
    if !(1..=65).contains(&precision) {
        return invalid(format_args!(
            "column {} has invalid TiDB decimal precision {precision}",
            c.name()
        ));
    }
    if !(0..=precision).contains(&scale) {
        return invalid(format_args!(
            "column {} has invalid TiDB decimal scale {scale} for precision {precision}",
            c.name()
        ));
    }

    let arrow_precision = u8::try_from(precision).expect("validated TiDB decimal precision");
    let arrow_scale = i8::try_from(scale).expect("validated TiDB decimal scale");
    let value = DecimalValue {
        precision: arrow_precision.into(),
        scale: u32::try_from(arrow_scale).expect("validated nonnegative decimal scale"),
    };
    Ok(if arrow_precision <= 38 {
        configured_column::<Decimal128Type, _>(
            c,
            ArrowDataType::Decimal128(arrow_precision, arrow_scale),
            value,
        )
    } else {
        configured_column::<Decimal256Type, _>(
            c,
            ArrowDataType::Decimal256(arrow_precision, arrow_scale),
            value,
        )
    })
}

fn value_conversion_error(column: &str, source: ArrowValueConversionError) -> crate::Error {
    match source {
        ArrowValueConversionError::InvalidDateTime(value) => {
            ParquetTypeConversionError::InvalidDateTime {
                column_name: column.to_owned(),
                year: value.year(),
                month: value.month(),
                day: value.day(),
                hour: value.hour(),
                minute: value.minute(),
                second: value.second(),
                microsecond: value.micro(),
            }
            .into()
        }
        ArrowValueConversionError::IntegerOutOfI32Range { value } => raw_error(format_args!(
            "column {column} date value {value} exceeds Arrow Date32 range"
        )),
        ArrowValueConversionError::InvalidDecimalValue { value, reason } => raw_error(
            format_args!("column {column} has invalid decimal value {value}: {reason}"),
        ),
    }
}

fn datetime_micros(
    value: tidb_query_datatype::codec::mysql::Time,
) -> std::result::Result<i64, ArrowValueConversionError> {
    NaiveDate::from_ymd_opt(value.year() as i32, value.month(), value.day())
        .and_then(|date| {
            date.and_hms_micro_opt(value.hour(), value.minute(), value.second(), value.micro())
        })
        .map(|datetime| datetime.and_utc().timestamp_micros())
        .ok_or(ArrowValueConversionError::InvalidDateTime(value))
}

fn date_days_since_epoch(
    value: tidb_query_datatype::codec::mysql::Time,
) -> std::result::Result<i32, ArrowValueConversionError> {
    let date = NaiveDate::from_ymd_opt(value.year() as i32, value.month(), value.day())
        .ok_or(ArrowValueConversionError::InvalidDateTime(value))?;
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid unix epoch date");
    i32::try_from(date.signed_duration_since(epoch).num_days()).map_err(|_| {
        ArrowValueConversionError::IntegerOutOfI32Range {
            value: date.to_string(),
        }
    })
}

fn invalid_decimal_value(
    value: &Decimal,
    reason: impl std::fmt::Display,
) -> ArrowValueConversionError {
    ArrowValueConversionError::InvalidDecimalValue {
        value: value.to_string(),
        reason: reason.to_string(),
    }
}

fn decimal_unscaled_i128(
    value: &Decimal,
    precision: u32,
    scale: u32,
) -> std::result::Result<i128, ArrowValueConversionError> {
    let scale =
        u8::try_from(scale).map_err(|_| invalid_decimal_value(value, "scale does not fit u8"))?;
    let unscaled = match value.to_unscaled_u128(scale) {
        DecimalRes::Ok(value) => Ok(value),
        DecimalRes::Truncated(_) => Err(invalid_decimal_value(
            value,
            format_args!("fraction has more than {scale} significant digit(s)"),
        )),
        DecimalRes::Overflow(_) => Err(invalid_decimal_value(
            value,
            "unscaled decimal overflows u128",
        )),
    }?;
    let significant_digits = unscaled.checked_ilog10().unwrap_or(0) as usize + 1;
    if significant_digits > precision as usize {
        return Err(invalid_decimal_value(
            value,
            format_args!("precision {significant_digits} exceeds declared precision {precision}"),
        ));
    }

    let unscaled = i128::try_from(unscaled)
        .map_err(|_| invalid_decimal_value(value, "unscaled decimal overflows i128"))?;
    if value.is_negative() {
        unscaled
            .checked_neg()
            .ok_or_else(|| invalid_decimal_value(value, "unscaled decimal overflows i128"))
    } else {
        Ok(unscaled)
    }
}

fn decimal_unscaled_i256(
    value: &Decimal,
    precision: u32,
    scale: u32,
) -> std::result::Result<i256, ArrowValueConversionError> {
    let rendered = value.to_string();
    let unsigned = rendered.strip_prefix('-').unwrap_or(&rendered);
    let (integer, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let scale = usize::try_from(scale)
        .map_err(|_| invalid_decimal_value(value, "scale does not fit usize"))?;
    if fraction.len() > scale
        && fraction.as_bytes()[scale..]
            .iter()
            .any(|digit| *digit != b'0')
    {
        return Err(invalid_decimal_value(
            value,
            format_args!("fraction has more than {scale} significant digit(s)"),
        ));
    }

    let mut digits = String::with_capacity(integer.len().saturating_add(scale).saturating_add(1));
    digits.push_str(integer);
    digits.extend(fraction.bytes().take(scale).map(char::from));
    digits.extend(std::iter::repeat_n(
        '0',
        scale.saturating_sub(fraction.len()),
    ));
    let significant_digits = digits.trim_start_matches('0').len().max(1);
    if significant_digits > precision as usize {
        return Err(invalid_decimal_value(
            value,
            format_args!("precision {significant_digits} exceeds declared precision {precision}"),
        ));
    }
    if value.is_negative() && digits.bytes().any(|digit| digit != b'0') {
        digits.insert(0, '-');
    }
    i256::from_string(&digits)
        .ok_or_else(|| invalid_decimal_value(value, "unscaled decimal overflows i256"))
}
