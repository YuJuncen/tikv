// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;

use arrow_array::builder::{BooleanBuilder, FixedSizeBinaryBuilder};
use arrow_schema::DataType as ArrowDataType;
use tidb_query_datatype::{FieldTypeAccessor, UNSPECIFIED_LENGTH, codec::data_type::Int};

use super::{
    ArrowKernel, ColumnMeta, CompiledColumn, Result, TIDB_BIT_WIDTH_META_KEY, arrow_builder_error,
    column_with_metadata, invalid, source::IntSource,
};

struct BooleanBitKernel;

impl ArrowKernel for BooleanBitKernel {
    type Source = IntSource;
    type Builder = BooleanBuilder;

    fn data_type(&self) -> ArrowDataType {
        ArrowDataType::Boolean
    }

    fn new_builder(&self, capacity: usize) -> Self::Builder {
        BooleanBuilder::with_capacity(capacity)
    }

    fn append_value(&self, builder: &mut Self::Builder, value: &Int, column: &str) -> Result<()> {
        match *value {
            0 => builder.append_value(false),
            1 => builder.append_value(true),
            value => {
                return invalid(format_args!(
                    "column {column} has invalid BIT(1) value {value}"
                ));
            }
        }
        Ok(())
    }

    fn append_null(&self, builder: &mut Self::Builder) {
        builder.append_null();
    }
}

struct FixedBitKernel {
    bit_width: u32,
    byte_width: i32,
}

impl ArrowKernel for FixedBitKernel {
    type Source = IntSource;
    type Builder = FixedSizeBinaryBuilder;

    fn data_type(&self) -> ArrowDataType {
        ArrowDataType::FixedSizeBinary(self.byte_width)
    }

    fn new_builder(&self, capacity: usize) -> Self::Builder {
        FixedSizeBinaryBuilder::with_capacity(capacity, self.byte_width)
    }

    fn append_value(&self, builder: &mut Self::Builder, value: &Int, column: &str) -> Result<()> {
        let bytes = bit_value_bytes(*value as u64, self.bit_width, self.byte_width, column)?;
        builder
            .append_value(bytes)
            .map_err(|err| arrow_builder_error(column, err))
    }

    fn append_null(&self, builder: &mut Self::Builder) {
        builder.append_null();
    }
}

pub(super) fn column(c: ColumnMeta<'_>) -> Result<CompiledColumn> {
    let width = match c.field_type.flen() {
        UNSPECIFIED_LENGTH | 0 => 1,
        width if (1..=64).contains(&width) => width,
        width => {
            return invalid(format_args!(
                "column {} has invalid BIT width {width}",
                c.name()
            ));
        }
    };
    let width = u32::try_from(width).expect("BIT width is positive");
    let mut metadata = HashMap::new();
    metadata.insert(TIDB_BIT_WIDTH_META_KEY.to_owned(), width.to_string());
    if width == 1 {
        Ok(column_with_metadata(c, metadata, BooleanBitKernel))
    } else {
        Ok(column_with_metadata(
            c,
            metadata,
            FixedBitKernel {
                bit_width: width,
                byte_width: i32::try_from(width.div_ceil(8)).expect("BIT width is at most 64"),
            },
        ))
    }
}

fn bit_value_bytes(value: u64, bit_width: u32, byte_width: i32, column: &str) -> Result<Vec<u8>> {
    if bit_width < 64 && value >= (1_u64 << bit_width) {
        return invalid(format_args!(
            "column {column} BIT({bit_width}) value {value} exceeds its declared width"
        ));
    }
    let byte_width = usize::try_from(byte_width).expect("validated fixed binary width");
    let bytes = value.to_be_bytes();
    Ok(bytes[bytes.len() - byte_width..].to_vec())
}
