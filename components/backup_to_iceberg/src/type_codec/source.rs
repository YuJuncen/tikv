// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use tidb_query_datatype::codec::data_type::{
    BytesRef, ChunkRef, ChunkedVecBytes, ChunkedVecEnum, ChunkedVecJson, ChunkedVecSized,
    ChunkedVecVectorFloat32, DateTime, Duration, EnumRef, Int, JsonRef, Real, VectorFloat32Ref,
    VectorValue,
};

use super::{Result, raw_error};
use crate::error::VecValKind;

pub(super) trait TiDbSource: Send + Sync + 'static {
    type Values;
    type Item<'a>
    where
        Self: 'a;

    fn project<'a>(values: &'a VectorValue, column: &str) -> Result<&'a Self::Values>;
    fn value_at(values: &Self::Values, row: usize) -> Option<Self::Item<'_>>;
}

macro_rules! tidb_sources {
    ($($source:ident: $variant:ident => $values:ty, $item:ty;)*) => {
        $(
            pub(super) struct $source;

            impl TiDbSource for $source {
                type Values = $values;
                type Item<'a> = $item;

                fn project<'a>(values: &'a VectorValue, column: &str) -> Result<&'a $values> {
                    let VectorValue::$variant(projected) = values else {
                        return Err(unexpected_vector_value(
                            column,
                            VecValKind::$variant,
                            values,
                        ));
                    };
                    Ok(projected)
                }

                fn value_at(values: &Self::Values, row: usize) -> Option<Self::Item<'_>> {
                    values.get_option_ref(row)
                }
            }
        )*
    };
}

tidb_sources! {
    IntSource: Int => ChunkedVecSized<Int>, &'a Int;
    RealSource: Real => ChunkedVecSized<Real>, &'a Real;
    DecimalSource: Decimal => ChunkedVecSized<tidb_query_datatype::codec::mysql::Decimal>,
        &'a tidb_query_datatype::codec::mysql::Decimal;
    BytesSource: Bytes => ChunkedVecBytes, BytesRef<'a>;
    DateTimeSource: DateTime => ChunkedVecSized<DateTime>, &'a DateTime;
    DurationSource: Duration => ChunkedVecSized<Duration>, &'a Duration;
    JsonSource: Json => ChunkedVecJson, JsonRef<'a>;
    EnumSource: Enum => ChunkedVecEnum, EnumRef<'a>;
    VectorSource: VectorFloat32 => ChunkedVecVectorFloat32, VectorFloat32Ref<'a>;
}

fn unexpected_vector_value(
    column: &str,
    expected: VecValKind,
    actual: &VectorValue,
) -> crate::Error {
    raw_error(format_args!(
        "column {column} expected {expected} value but decoded vector has {}",
        VecValKind::of(actual)
    ))
}
