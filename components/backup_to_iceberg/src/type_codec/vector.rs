// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use arrow_array::builder::{FixedSizeListBuilder, Float32Builder};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, FieldRef};
use tidb_query_datatype::{FieldTypeAccessor, codec::data_type::VectorFloat32Ref};

use super::{
    ArrowKernel, ColumnMeta, CompiledColumn, Result, invalid, plain_column, required_positive_i32,
    source::VectorSource,
};

struct VectorKernel {
    dimension: i32,
    element: FieldRef,
}

impl ArrowKernel for VectorKernel {
    type Source = VectorSource;
    type Builder = FixedSizeListBuilder<Float32Builder>;

    fn data_type(&self) -> ArrowDataType {
        ArrowDataType::FixedSizeList(self.element.clone(), self.dimension)
    }

    fn new_builder(&self, capacity: usize) -> Self::Builder {
        let child_capacity = capacity.saturating_mul(self.dimension as usize);
        FixedSizeListBuilder::with_capacity(
            Float32Builder::with_capacity(child_capacity),
            self.dimension,
            capacity,
        )
        .with_field(self.element.clone())
    }

    fn append_value(
        &self,
        builder: &mut Self::Builder,
        value: VectorFloat32Ref<'_>,
        column: &str,
    ) -> Result<()> {
        if value.len() != self.dimension as usize {
            return invalid(format_args!(
                "column {column} has vector dimension {}, expected {}",
                value.len(),
                self.dimension
            ));
        }
        for element in value.iter() {
            builder.values().append_value(element);
        }
        builder.append(true);
        Ok(())
    }

    fn append_null(&self, builder: &mut Self::Builder) {
        for _ in 0..self.dimension {
            builder.values().append_value(0.0);
        }
        builder.append(false);
    }
}

pub(super) fn column(c: ColumnMeta<'_>) -> Result<CompiledColumn> {
    let dimension =
        required_positive_i32(c.name(), "VECTOR FLOAT32 dimension", c.field_type.flen())?;
    Ok(plain_column(
        c,
        VectorKernel {
            dimension,
            element: Arc::new(ArrowField::new("item", ArrowDataType::Float32, false)),
        },
    ))
}
