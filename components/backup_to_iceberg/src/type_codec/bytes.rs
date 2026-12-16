// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{borrow::Cow, marker::PhantomData, str};

use arrow_array::{
    builder::{FixedSizeBinaryBuilder, GenericByteBuilder},
    types::{BinaryType, ByteArrayType, LargeBinaryType, LargeUtf8Type, Utf8Type},
};
use arrow_schema::DataType as ArrowDataType;
use tidb_query_datatype::{
    Charset, FieldTypeAccessor, FieldTypeTp,
    codec::{
        collation::{
            Encoding,
            encoding::{EncodingGb18030, EncodingGbk},
        },
        data_type::BytesRef,
    },
};

use super::{
    ArrowKernel, ColumnMeta, CompiledColumn, Result, arrow_builder_error, column_charset,
    invalid_text_error, plain_column, required_positive_i32, source::BytesSource,
};

struct Utf8Kernel<T> {
    charset: Charset,
    _offset: PhantomData<fn() -> T>,
}

impl<T> ArrowKernel for Utf8Kernel<T>
where
    T: ByteArrayType<Native = str>,
{
    type Source = BytesSource;
    type Builder = GenericByteBuilder<T>;

    fn data_type(&self) -> ArrowDataType {
        T::DATA_TYPE
    }

    fn new_builder(&self, capacity: usize) -> Self::Builder {
        GenericByteBuilder::with_capacity(capacity, capacity * 16)
    }

    fn append_value(
        &self,
        builder: &mut Self::Builder,
        value: BytesRef<'_>,
        column: &str,
    ) -> Result<()> {
        let text = decode_text(self.charset, value)
            .map_err(|reason| invalid_text_error(column, reason))?;
        builder.append_value(text.as_ref());
        Ok(())
    }

    fn append_null(&self, builder: &mut Self::Builder) {
        builder.append_null();
    }
}

struct BinaryKernel<T>(PhantomData<fn() -> T>);

impl<T> ArrowKernel for BinaryKernel<T>
where
    T: ByteArrayType<Native = [u8]>,
{
    type Source = BytesSource;
    type Builder = GenericByteBuilder<T>;

    fn data_type(&self) -> ArrowDataType {
        T::DATA_TYPE
    }

    fn new_builder(&self, capacity: usize) -> Self::Builder {
        GenericByteBuilder::with_capacity(capacity, capacity * 16)
    }

    fn append_value(
        &self,
        builder: &mut Self::Builder,
        value: BytesRef<'_>,
        _: &str,
    ) -> Result<()> {
        builder.append_value(value);
        Ok(())
    }

    fn append_null(&self, builder: &mut Self::Builder) {
        builder.append_null();
    }
}

struct FixedBinaryKernel {
    byte_width: i32,
}

impl ArrowKernel for FixedBinaryKernel {
    type Source = BytesSource;
    type Builder = FixedSizeBinaryBuilder;

    fn data_type(&self) -> ArrowDataType {
        ArrowDataType::FixedSizeBinary(self.byte_width)
    }

    fn new_builder(&self, capacity: usize) -> Self::Builder {
        FixedSizeBinaryBuilder::with_capacity(capacity, self.byte_width)
    }

    fn append_value(
        &self,
        builder: &mut Self::Builder,
        value: BytesRef<'_>,
        column: &str,
    ) -> Result<()> {
        builder
            .append_value(value)
            .map_err(|err| arrow_builder_error(column, err))
    }

    fn append_null(&self, builder: &mut Self::Builder) {
        builder.append_null();
    }
}

pub(super) fn column(c: ColumnMeta<'_>) -> Result<CompiledColumn> {
    if c.info.field_type.charset == "binary"
        || (c.info.field_type.charset.is_empty() && c.field_type.is_binary_string_like())
    {
        return match c.field_type.tp() {
            FieldTypeTp::String if c.field_type.flen() > 0 => {
                let byte_width =
                    required_positive_i32(c.name(), "fixed binary length", c.field_type.flen())?;
                Ok(plain_column(c, FixedBinaryKernel { byte_width }))
            }
            FieldTypeTp::LongBlob => Ok(plain_column(
                c,
                BinaryKernel::<LargeBinaryType>(PhantomData),
            )),
            _ => Ok(plain_column(c, BinaryKernel::<BinaryType>(PhantomData))),
        };
    }

    let charset = column_charset(c)?;
    match c.field_type.tp() {
        FieldTypeTp::LongBlob => Ok(plain_column(
            c,
            Utf8Kernel::<LargeUtf8Type> {
                charset,
                _offset: PhantomData,
            },
        )),
        _ => Ok(plain_column(
            c,
            Utf8Kernel::<Utf8Type> {
                charset,
                _offset: PhantomData,
            },
        )),
    }
}

pub(super) fn decode_text(
    charset: Charset,
    value: &[u8],
) -> std::result::Result<Cow<'_, str>, String> {
    match charset {
        // `EncodingLatin1` follows the UTF-8-compatible decoded-row contract.
        // Binary can reach this branch for ENUM labels, which must be Arrow UTF-8.
        Charset::Utf8 | Charset::Utf8Mb4 | Charset::Latin1 | Charset::Binary => {
            str::from_utf8(value)
                .map(Cow::Borrowed)
                .map_err(|err| err.to_string())
        }
        Charset::Ascii => {
            if !value.is_ascii() {
                return Err("value is not valid ASCII".to_owned());
            }
            Ok(Cow::Borrowed(
                str::from_utf8(value).expect("ASCII is valid UTF-8"),
            ))
        }
        Charset::Gbk => decoded_text::<EncodingGbk>(value),
        Charset::Gb18030 => decoded_text::<EncodingGb18030>(value),
    }
}

fn decoded_text<E: Encoding>(value: &[u8]) -> std::result::Result<Cow<'_, str>, String> {
    let decoded = E::decode(value).map_err(|err| err.to_string())?;
    String::from_utf8(decoded)
        .map(Cow::Owned)
        .map_err(|err| err.to_string())
}
