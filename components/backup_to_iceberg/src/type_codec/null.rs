// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use arrow_array::builder::NullBuilder;
use arrow_schema::DataType as ArrowDataType;
use tidb_query_datatype::codec::data_type::{ScalarValueRef, VectorValue};

use super::{ArrowKernel, Result, invalid, source::TiDbSource};

pub(super) struct NullSource;

impl TiDbSource for NullSource {
    type Values = VectorValue;
    type Item<'a> = ScalarValueRef<'a>;

    fn project<'a>(values: &'a VectorValue, _: &str) -> Result<&'a Self::Values> {
        Ok(values)
    }

    fn value_at(values: &Self::Values, row: usize) -> Option<Self::Item<'_>> {
        Some(values.get_scalar_ref(row))
    }
}

pub(super) struct NullKernel;

impl ArrowKernel for NullKernel {
    type Source = NullSource;
    type Builder = NullBuilder;

    fn data_type(&self) -> ArrowDataType {
        ArrowDataType::Null
    }

    fn new_builder(&self, _: usize) -> Self::Builder {
        NullBuilder::new()
    }

    fn append_value(
        &self,
        builder: &mut Self::Builder,
        value: ScalarValueRef<'_>,
        column: &str,
    ) -> Result<()> {
        if !scalar_is_null(value) {
            return invalid(format_args!(
                "column {column} has a non-null value for Arrow Null type"
            ));
        }
        builder.append_null();
        Ok(())
    }

    fn append_null(&self, builder: &mut Self::Builder) {
        builder.append_null();
    }
}

fn scalar_is_null(value: ScalarValueRef<'_>) -> bool {
    matches!(
        value,
        ScalarValueRef::Int(None)
            | ScalarValueRef::Real(None)
            | ScalarValueRef::Decimal(None)
            | ScalarValueRef::Bytes(None)
            | ScalarValueRef::DateTime(None)
            | ScalarValueRef::Duration(None)
            | ScalarValueRef::Json(None)
            | ScalarValueRef::Enum(None)
            | ScalarValueRef::Set(None)
            | ScalarValueRef::VectorFloat32(None)
    )
}
