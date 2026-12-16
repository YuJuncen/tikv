// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, sync::Arc};

use anyhow::Context;
use arrow_array::{builder::StringDictionaryBuilder, types::UInt16Type};
use arrow_schema::DataType as ArrowDataType;
use tidb_query_datatype::{Charset, codec::data_type::EnumRef};

use super::{
    ArrowKernel, ColumnMeta, CompiledColumn, Result, TIDB_ENUM_VALUES_META_KEY,
    arrow_builder_error, bytes::decode_text, column_charset, column_with_metadata, invalid,
    invalid_text_error, source::EnumSource,
};

struct EnumKernel {
    charset: Charset,
    domain: Arc<[String]>,
}

impl ArrowKernel for EnumKernel {
    type Source = EnumSource;
    type Builder = StringDictionaryBuilder<UInt16Type>;

    fn data_type(&self) -> ArrowDataType {
        ArrowDataType::Dictionary(
            Box::new(ArrowDataType::UInt16),
            Box::new(ArrowDataType::Utf8),
        )
    }

    fn new_builder(&self, capacity: usize) -> Self::Builder {
        StringDictionaryBuilder::with_capacity(capacity, self.domain.len().max(8), capacity * 16)
    }

    fn append_value(
        &self,
        builder: &mut Self::Builder,
        value: EnumRef<'_>,
        column: &str,
    ) -> Result<()> {
        let text = decode_text(self.charset, value.name())
            .map_err(|reason| invalid_text_error(column, reason))?;
        builder
            .append(text.as_ref())
            .map_err(|err| arrow_builder_error(column, err))?;
        Ok(())
    }

    fn append_null(&self, builder: &mut Self::Builder) {
        builder.append_null();
    }
}

pub(super) fn column(c: ColumnMeta<'_>) -> Result<CompiledColumn> {
    let domain: Arc<[String]> = c.info.field_type.elems.clone().unwrap_or_default().into();
    let metadata = HashMap::from([(
        TIDB_ENUM_VALUES_META_KEY.to_owned(),
        serde_json::to_string(domain.as_ref())
            .with_context(|| format!("failed to encode ENUM members for column {}", c.name()))?,
    )]);
    let charset = column_charset(c)?;
    if domain.len() > u16::MAX as usize {
        return invalid(format_args!(
            "column {} has {} ENUM members; Arrow UInt16 dictionary keys support at most {}",
            c.name(),
            domain.len(),
            u16::MAX
        ));
    }
    Ok(column_with_metadata(
        c,
        metadata,
        EnumKernel { charset, domain },
    ))
}
