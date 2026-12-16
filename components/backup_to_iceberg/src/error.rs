// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::fmt;

use thiserror::Error as ThisError;
use tidb_query_datatype::codec::{data_type::VectorValue, mysql::Time};

/// TiDB decoded vector type accepted by one Arrow conversion branch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum VecValKind {
    Int,
    Real,
    Decimal,
    Bytes,
    DateTime,
    Duration,
    Json,
    Enum,
    Set,
    VectorFloat32,
}

impl VecValKind {
    pub(crate) fn of(value: &VectorValue) -> Self {
        match value {
            VectorValue::Int(_) => Self::Int,
            VectorValue::Real(_) => Self::Real,
            VectorValue::Decimal(_) => Self::Decimal,
            VectorValue::Bytes(_) => Self::Bytes,
            VectorValue::DateTime(_) => Self::DateTime,
            VectorValue::Duration(_) => Self::Duration,
            VectorValue::Json(_) => Self::Json,
            VectorValue::Enum(_) => Self::Enum,
            VectorValue::Set(_) => Self::Set,
            VectorValue::VectorFloat32(_) => Self::VectorFloat32,
        }
    }
}

impl fmt::Display for VecValKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Int => f.write_str("VectorValue::Int"),
            Self::Real => f.write_str("VectorValue::Real"),
            Self::Decimal => f.write_str("VectorValue::Decimal"),
            Self::Bytes => f.write_str("VectorValue::Bytes"),
            Self::DateTime => f.write_str("VectorValue::DateTime"),
            Self::Duration => f.write_str("VectorValue::Duration"),
            Self::Json => f.write_str("VectorValue::Json"),
            Self::Enum => f.write_str("VectorValue::Enum"),
            Self::Set => f.write_str("VectorValue::Set"),
            Self::VectorFloat32 => f.write_str("VectorValue::VectorFloat32"),
        }
    }
}

/// Structured failures raised while converting TiDB values to Arrow.
#[derive(Clone, Debug, PartialEq, Eq, ThisError)]
#[non_exhaustive]
pub enum ParquetTypeConversionError {
    #[error("column {column_name} is null but the Arrow field is required")]
    RequiredFieldNull { column_name: String },
    #[error(
        "column {column_name} has invalid TiDB datetime {year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{microsecond:06}"
    )]
    InvalidDateTime {
        column_name: String,
        year: u32,
        month: u32,
        day: u32,
        hour: u32,
        minute: u32,
        second: u32,
        microsecond: u32,
    },
}

/// Failure while converting one decoded TiDB value without column or row
/// context. Callers that know the output column attach that context later.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ArrowValueConversionError {
    InvalidDateTime(Time),
    IntegerOutOfI32Range { value: String },
    InvalidDecimalValue { value: String, reason: String },
}
