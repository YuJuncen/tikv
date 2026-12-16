// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Iceberg field IDs and the minimal Arrow lowering required for writes,
//! including string lowering for decimals wider than Iceberg supports.

use std::sync::Arc;

use anyhow::{Context, bail};
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, make_array};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef, TimeUnit};
use iceberg::{
    arrow::{arrow_schema_to_schema, schema_to_arrow_schema},
    spec::Schema as IcebergSpecSchema,
};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use crate::Result;

/// Arrow write schema and derived Iceberg schema for one sink.
#[derive(Debug)]
pub(crate) struct IcebergSinkSchema {
    canonical_arrow_schema: SchemaRef,
    write_arrow_schema: SchemaRef,
    iceberg_schema: IcebergSpecSchema,
}

impl IcebergSinkSchema {
    pub(crate) fn new(canonical_arrow_schema: SchemaRef) -> Result<Self> {
        let iceberg_input_schema = build_iceberg_input_schema(&canonical_arrow_schema)?;
        let iceberg_schema = arrow_schema_to_schema(&iceberg_input_schema)
            .context("failed to derive Iceberg schema from Arrow schema")?;
        // The official Parquet writer derives its Arrow input schema from the
        // Iceberg schema. Use that exact schema as the lowering target because
        // the round trip canonicalizes dictionaries, list shapes, binary
        // offsets, and UTC timezone spelling.
        let write_arrow_schema = Arc::new(
            schema_to_arrow_schema(&iceberg_schema)
                .context("failed to derive official Iceberg writer Arrow schema")?,
        );
        Ok(Self {
            canonical_arrow_schema,
            write_arrow_schema,
            iceberg_schema,
        })
    }

    pub(crate) fn write_arrow_schema(&self) -> SchemaRef {
        self.write_arrow_schema.clone()
    }

    pub(crate) fn iceberg_schema(&self) -> IcebergSpecSchema {
        self.iceberg_schema.clone()
    }

    pub(crate) fn lower_batch(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        if batch.schema().as_ref() != self.canonical_arrow_schema.as_ref() {
            bail!("record batch does not use the table's canonical Arrow schema");
        }

        let options = CastOptions {
            safe: false,
            ..Default::default()
        };
        let arrays = batch
            .columns()
            .iter()
            .zip(self.write_arrow_schema.fields())
            .map(|(array, field)| {
                if array.data_type() == field.data_type() {
                    Ok(array.clone())
                } else {
                    let casted = cast_with_options(array.as_ref(), field.data_type(), &options)
                        .with_context(|| {
                            format!(
                                "failed to lower Arrow column {} from {:?} to {:?} for Iceberg",
                                field.name(),
                                array.data_type(),
                                field.data_type()
                            )
                        })?;
                    attach_nested_field_metadata(casted, field.data_type()).with_context(|| {
                        format!(
                            "failed to attach Iceberg field IDs to Arrow column {}",
                            field.name()
                        )
                    })
                }
            })
            .collect::<Result<Vec<_>>>()?;

        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        RecordBatch::try_new_with_options(self.write_arrow_schema(), arrays, &options)
            .context("failed to build Iceberg Arrow record batch")
    }
}

fn attach_nested_field_metadata(array: ArrayRef, data_type: &DataType) -> Result<ArrayRef> {
    if array.data_type() == data_type {
        return Ok(array);
    }
    if !array.data_type().equals_datatype(data_type) {
        bail!(
            "lowered Arrow array has type {:?}, expected {data_type:?}",
            array.data_type()
        );
    }

    let data = array
        .to_data()
        .into_builder()
        .data_type(data_type.clone())
        .build()
        .context("failed to rebuild Arrow array with Iceberg field metadata")?;
    Ok(make_array(data))
}

fn build_iceberg_input_schema(schema: &Schema) -> Result<Schema> {
    let mut next_id = 1_i64;
    let fields = schema
        .fields()
        .iter()
        .map(|field| iceberg_input_field(field, &mut next_id).map(Arc::new))
        .collect::<Result<Vec<FieldRef>>>()?;
    Ok(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

fn iceberg_input_field(field: &Field, next_id: &mut i64) -> Result<Field> {
    let field_id = i32::try_from(*next_id).with_context(|| {
        format!(
            "too many Iceberg fields to assign an ID for {}",
            field.name()
        )
    })?;
    *next_id = next_id
        .checked_add(1)
        .context("Iceberg field ID counter overflowed")?;

    let data_type = match field.data_type() {
        DataType::UInt8 | DataType::UInt16 => DataType::Int32,
        DataType::UInt32 => DataType::Int64,
        DataType::UInt64 => DataType::Decimal128(20, 0),
        DataType::Decimal256(..) => DataType::Utf8,
        DataType::Duration(TimeUnit::Nanosecond) => DataType::Int64,
        // Iceberg has no dictionary type. Its Arrow writer accepts the
        // dictionary value type selected here after lowering the batch.
        DataType::Dictionary(_, value) => value.as_ref().clone(),
        DataType::List(element) => DataType::List(Arc::new(iceberg_input_field(element, next_id)?)),
        DataType::FixedSizeList(element, size) => {
            DataType::FixedSizeList(Arc::new(iceberg_input_field(element, next_id)?), *size)
        }
        data_type => data_type.clone(),
    };
    let mut metadata = field.metadata().clone();
    metadata.insert(PARQUET_FIELD_ID_META_KEY.to_owned(), field_id.to_string());
    Ok(field
        .clone()
        .with_data_type(data_type)
        .with_metadata(metadata))
}

#[cfg(test)]
mod tests {
    use arrow_array::{
        ArrayRef, Decimal128Array, Decimal256Array, Float32Array, ListArray, StringArray,
        UInt64Array,
        builder::{
            FixedSizeListBuilder, Float32Builder, ListBuilder, StringBuilder,
            StringDictionaryBuilder,
        },
        types::UInt16Type,
    };
    use arrow_buffer::i256;
    use iceberg::spec::{PrimitiveType, Type};

    use super::*;
    #[test]
    fn builds_writable_batch_with_minimal_lowering() {
        let canonical_schema = Arc::new(Schema::new(vec![
            Field::new("unsigned", DataType::UInt64, false),
            Field::new(
                "enum",
                DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
                false,
            ),
            Field::new(
                "set",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, false))),
                false,
            ),
            Field::new(
                "vector",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, false)), 3),
                false,
            ),
            Field::new("wide_decimal", DataType::Decimal256(39, 2), false),
        ]));

        let unsigned = Arc::new(UInt64Array::from(vec![0, u64::MAX])) as ArrayRef;
        let mut enum_builder = StringDictionaryBuilder::<UInt16Type>::new();
        enum_builder.append("small").unwrap();
        enum_builder.append("large").unwrap();
        let enums = Arc::new(enum_builder.finish()) as ArrayRef;
        let mut set_builder = ListBuilder::new(StringBuilder::new())
            .with_field(Arc::new(Field::new("item", DataType::Utf8, false)));
        set_builder.values().append_value("first");
        set_builder.append(true);
        set_builder.values().append_value("second");
        set_builder.append(true);
        let sets = Arc::new(set_builder.finish()) as ArrayRef;
        let mut vector_builder = FixedSizeListBuilder::new(Float32Builder::new(), 3)
            .with_field(Arc::new(Field::new("item", DataType::Float32, false)));
        vector_builder.values().append_slice(&[1.0, 2.0, 3.0]);
        vector_builder.append(true);
        vector_builder.values().append_slice(&[4.0, 5.0, 6.0]);
        vector_builder.append(true);
        let vectors = Arc::new(vector_builder.finish()) as ArrayRef;
        let wide_decimals = Arc::new(
            Decimal256Array::from(vec![
                "123456789012345678901234567890123456789"
                    .parse::<i256>()
                    .unwrap(),
                i256::from_i128(-12345),
            ])
            .with_precision_and_scale(39, 2)
            .unwrap(),
        ) as ArrayRef;
        let canonical_batch = RecordBatch::try_new(
            canonical_schema.clone(),
            vec![unsigned, enums, sets, vectors, wide_decimals],
        )
        .unwrap();

        let sink_schema = IcebergSinkSchema::new(canonical_schema).unwrap();
        let lowered = sink_schema.lower_batch(&canonical_batch).unwrap();

        assert_eq!(lowered.schema(), sink_schema.write_arrow_schema());
        assert_eq!(
            lowered
                .column(0)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap()
                .values(),
            &[0, u64::MAX as i128]
        );
        assert_eq!(
            lowered
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .map(Option::unwrap)
                .collect::<Vec<_>>(),
            ["small", "large"]
        );
        let sets = lowered
            .column(2)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(
            sets.values()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .map(Option::unwrap)
                .collect::<Vec<_>>(),
            ["first", "second"]
        );
        let vectors = lowered
            .column(3)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(
            vectors
                .values()
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap()
                .values(),
            &[1.0, 2.0, 3.0, 4.0, 5.0, 6.0]
        );
        assert_eq!(
            lowered
                .column(4)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .map(Option::unwrap)
                .collect::<Vec<_>>(),
            ["1234567890123456789012345678901234567.89", "-123.45"]
        );
        assert_eq!(
            sink_schema
                .iceberg_schema()
                .field_by_name("wide_decimal")
                .unwrap()
                .field_type
                .as_ref(),
            &Type::Primitive(PrimitiveType::String)
        );

        let fields = lowered.schema();
        assert_eq!(field_id(fields.field(0)), "1");
        assert_eq!(field_id(fields.field(1)), "2");
        assert_eq!(field_id(fields.field(2)), "3");
        let DataType::List(element) = fields.field(2).data_type() else {
            panic!("set is not a list")
        };
        assert_eq!(field_id(element), "4");
        assert_eq!(field_id(fields.field(3)), "5");
        let DataType::List(element) = fields.field(3).data_type() else {
            panic!("vector is not a list")
        };
        assert_eq!(field_id(element), "6");
        assert_eq!(field_id(fields.field(4)), "7");
    }

    fn field_id(field: &Field) -> &str {
        field
            .metadata()
            .get(PARQUET_FIELD_ID_META_KEY)
            .expect("write field has an Iceberg ID")
    }
}
