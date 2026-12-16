// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;

use arrow_array::{builder::GenericByteBuilder, types::Utf8Type};
use arrow_schema::DataType as ArrowDataType;
use tidb_query_datatype::codec::{convert::ToStringValue, data_type::JsonRef};

use super::{
    ArrowKernel, ColumnMeta, CompiledColumn, Result, TIDB_LOGICAL_TYPE_META_KEY, column_charset,
    column_with_metadata, source::JsonSource,
};

struct JsonKernel;

impl ArrowKernel for JsonKernel {
    type Source = JsonSource;
    type Builder = GenericByteBuilder<Utf8Type>;

    fn data_type(&self) -> ArrowDataType {
        ArrowDataType::Utf8
    }

    fn new_builder(&self, capacity: usize) -> Self::Builder {
        GenericByteBuilder::with_capacity(capacity, capacity * 16)
    }

    fn append_value(&self, builder: &mut Self::Builder, value: JsonRef<'_>, _: &str) -> Result<()> {
        builder.append_value(value.to_string_value());
        Ok(())
    }

    fn append_null(&self, builder: &mut Self::Builder) {
        builder.append_null();
    }
}

pub(super) fn column(c: ColumnMeta<'_>) -> Result<CompiledColumn> {
    // Preserve validation for every UTF-8 Arrow field, including JSON.
    column_charset(c)?;
    let metadata = HashMap::from([(TIDB_LOGICAL_TYPE_META_KEY.to_owned(), "json".to_owned())]);
    Ok(column_with_metadata(c, metadata, JsonKernel))
}
