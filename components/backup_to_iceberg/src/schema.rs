// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{borrow::Cow, sync::Arc};

use anyhow::{Context, bail, ensure};
use arrow_schema::{Schema, SchemaRef};
use serde::Deserialize;
use serde_json::Value;
use tidb_query_datatype::{
    Collation, FieldTypeAccessor, FieldTypeTp,
    codec::{
        Datum, datum,
        mysql::{Decimal, Duration, Json, Time, TimeType, VectorFloat32},
    },
    expr::EvalContext,
};

use crate::{
    Result,
    source::Table,
    type_codec::{NewCodec, compile_arrow_column},
};

// MySQL's PriKeyFlag bit in the TiDB FieldType JSON.
const PRIMARY_KEY_FLAG: u32 = 1 << 1;

#[derive(Deserialize)]
struct TableInfo {
    cols: Vec<ColumnInfo>,
    #[serde(default)]
    pk_is_handle: bool,
    #[serde(default)]
    is_common_handle: bool,
    #[serde(default)]
    index_info: Option<Vec<IndexInfo>>,
}

#[derive(Deserialize)]
struct IndexInfo {
    is_primary: bool,
    idx_cols: Vec<IndexColumn>,
}

#[derive(Deserialize)]
struct IndexColumn {
    offset: usize,
    length: isize,
}

#[derive(Deserialize)]
pub(crate) struct ColumnInfo {
    id: i64,
    pub(crate) name: Name,
    offset: usize,
    #[serde(default)]
    origin_default: Value,
    origin_default_bit: Option<String>,
    #[serde(default)]
    default_is_expr: bool,
    #[serde(default)]
    version: u64,
    #[serde(default)]
    generated_expr_string: String,
    #[serde(default)]
    generated_stored: bool,
    #[serde(default)]
    hidden: bool,
    #[serde(rename = "type")]
    pub(crate) field_type: FieldType,
}

#[derive(Deserialize)]
pub(crate) struct Name {
    #[serde(rename = "O")]
    pub(crate) o: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct FieldType {
    tp: i32,
    flag: u32,
    flen: i64,
    decimal: i32,
    pub(crate) charset: String,
    collate: String,
    pub(crate) elems: Option<Vec<String>>,
    array: Option<bool>,
}

pub(crate) struct Schemas {
    pub scan_columns: Vec<tipb::ColumnInfo>,
    pub primary_column_ids: Vec<i64>,
    pub primary_prefix_column_ids: Vec<i64>,
    pub arrow: SchemaRef,
    pub codecs: Vec<(usize, NewCodec)>,
}

impl Schemas {
    pub(crate) fn new(
        table: &Table,
        selection: &[String],
        legacy_collations: bool,
        datetime_as_string: bool,
    ) -> Result<Self> {
        let table_info: TableInfo =
            serde_json::from_value(table.table_info.clone()).context("decode TiDB table schema")?;
        let mut columns: Vec<_> = table_info
            .cols
            .iter()
            .filter(|column| !column.hidden)
            .collect();
        columns.sort_by_key(|column| column.offset);
        ensure!(!columns.is_empty(), "table has no visible columns");

        for name in selection {
            ensure!(
                columns
                    .iter()
                    .any(|column| column.name.o.eq_ignore_ascii_case(name)),
                "column {name:?} does not exist"
            );
        }

        let mut primary_column_ids = Vec::new();
        let mut primary_prefix_column_ids = Vec::new();
        if table_info.is_common_handle {
            let primary = table_info
                .index_info
                .as_deref()
                .unwrap_or_default()
                .iter()
                .find(|index| index.is_primary)
                .context("clustered table has no primary index metadata")?;
            for index_column in &primary.idx_cols {
                let column = table_info
                    .cols
                    .get(index_column.offset)
                    .context("primary index column offset is out of range")?;
                primary_column_ids.push(column.id);
                if index_column.length != -1 {
                    primary_prefix_column_ids.push(column.id);
                }
            }
        }

        let mut scan_columns = Vec::with_capacity(columns.len());
        let mut fields = Vec::new();
        let mut codecs = Vec::new();
        let mut ctx = EvalContext::default();
        for (offset, column) in columns.into_iter().enumerate() {
            let selected = selection.is_empty()
                || selection
                    .iter()
                    .any(|name| column.name.o.eq_ignore_ascii_case(name));
            let pb = column
                .to_tipb(table_info.pk_is_handle, &mut ctx, legacy_collations)
                .with_context(|| format!("convert schema for column {}", column.name.o))?;
            if selected {
                ensure!(
                    column.generated_expr_string.is_empty() || column.generated_stored,
                    "virtual generated column {} requires TiDB expression evaluation",
                    column.name.o
                );
                ensure!(
                    !pb.get_array(),
                    "array column {} is unsupported",
                    column.name.o
                );
                let (field, codec) = compile_arrow_column(column, &pb, datetime_as_string)?;
                fields.push(field);
                codecs.push((offset, codec));
            }
            scan_columns.push(pb);
        }
        Ok(Self {
            scan_columns,
            primary_column_ids,
            primary_prefix_column_ids,
            arrow: Arc::new(Schema::new(fields)),
            codecs,
        })
    }
}

impl ColumnInfo {
    fn to_tipb(
        &self,
        pk_is_handle: bool,
        ctx: &mut EvalContext,
        legacy_collations: bool,
    ) -> Result<tipb::ColumnInfo> {
        let ft = &self.field_type;
        let mut pb = tipb::ColumnInfo::new();
        pb.set_column_id(self.id);
        pb.set_tp(ft.tp);
        pb.set_flag(ft.flag as i32);
        pb.set_column_len(ft.flen.clamp(i32::MIN.into(), i32::MAX.into()) as i32);
        pb.set_decimal(ft.decimal);
        pb.set_array(ft.array.unwrap_or_default());
        let collation_id = collation(&ft.collate)? as i32;
        pb.set_collation(if legacy_collations {
            collation_id.abs()
        } else {
            collation_id
        });
        pb.set_elems(ft.elems.clone().unwrap_or_default().into());
        pb.set_pk_handle(pk_is_handle && ft.flag & PRIMARY_KEY_FLAG != 0);
        if !self.generated_expr_string.is_empty() && !self.generated_stored {
            pb.set_default_val(datum::DATUM_DATA_NULL.to_vec());
        } else if let Some(value) = self.default_datum(ctx, &pb)? {
            pb.set_default_val(datum::encode_value(ctx, &[value])?);
        }
        Ok(pb)
    }

    fn default_datum(&self, ctx: &mut EvalContext, pb: &tipb::ColumnInfo) -> Result<Option<Datum>> {
        if pb.tp() == FieldTypeTp::Bit {
            return self
                .origin_default_bit
                .as_deref()
                .map(|encoded| {
                    let bytes = base64::decode(encoded)?;
                    ensure!(bytes.len() <= 8, "BIT default is wider than 64 bits");
                    let mut padded = [0; 8];
                    padded[8 - bytes.len()..].copy_from_slice(&bytes);
                    Ok(Datum::U64(u64::from_be_bytes(padded)))
                })
                .transpose();
        }
        let value = match &self.origin_default {
            Value::Null => return Ok(None),
            Value::String(s) => Cow::Borrowed(s.as_str()),
            value => Cow::Owned(value.to_string()),
        };
        let value = value.as_ref();
        let datum = match pb.tp() {
            FieldTypeTp::Tiny
            | FieldTypeTp::Short
            | FieldTypeTp::Int24
            | FieldTypeTp::Long
            | FieldTypeTp::LongLong
                if pb.is_unsigned() =>
            {
                Datum::U64(value.parse()?)
            }
            FieldTypeTp::Tiny
            | FieldTypeTp::Short
            | FieldTypeTp::Int24
            | FieldTypeTp::Long
            | FieldTypeTp::LongLong
            | FieldTypeTp::Year => Datum::I64(value.parse()?),
            FieldTypeTp::Float | FieldTypeTp::Double => Datum::F64(value.parse()?),
            FieldTypeTp::NewDecimal => Datum::Dec(Decimal::from_bytes(value.as_bytes())?.unwrap()),
            FieldTypeTp::Date | FieldTypeTp::DateTime | FieldTypeTp::Timestamp => {
                let tp = TimeType::try_from(pb.tp())?;
                let fsp = self.field_type.decimal as i8;
                // Older TiDB versions stored timestamp defaults in the server time zone.
                ensure!(
                    tp != TimeType::Timestamp || self.version > 0,
                    "legacy timestamp default requires the TiDB server time zone"
                );
                Datum::Time(Time::parse(ctx, value, tp, fsp, false)?)
            }
            FieldTypeTp::Duration => {
                Datum::Dur(Duration::parse(ctx, value, self.field_type.decimal as i8)?)
            }
            FieldTypeTp::Enum => {
                let ordinal = if value.is_empty() {
                    0
                } else {
                    pb.get_elems()
                        .iter()
                        .position(|label| label == value)
                        .context("enum default is missing from the schema")?
                        + 1
                };
                Datum::U64(ordinal as u64)
            }
            FieldTypeTp::Json if !self.default_is_expr => Datum::Json(value.parse::<Json>()?),
            FieldTypeTp::TiDbVectorFloat32 if !self.default_is_expr => {
                let values: Vec<f32> = serde_json::from_str(value)?;
                Datum::VectorFloat32(VectorFloat32::from_f32(values)?)
            }
            FieldTypeTp::String
            | FieldTypeTp::VarString
            | FieldTypeTp::VarChar
            | FieldTypeTp::TinyBlob
            | FieldTypeTp::MediumBlob
            | FieldTypeTp::LongBlob
            | FieldTypeTp::Blob
                if !self.default_is_expr =>
            {
                Datum::Bytes(value.as_bytes().to_vec())
            }
            FieldTypeTp::Null => Datum::Null,
            tp => bail!("unsupported default for TiDB type {tp:?}"),
        };
        Ok(Some(datum))
    }
}

fn collation(name: &str) -> Result<Collation> {
    Ok(match name {
        "" | "binary" => Collation::Binary,
        "ascii_bin" | "utf8_bin" | "utf8mb4_bin" => Collation::Utf8Mb4Bin,
        "utf8_general_ci" | "utf8mb4_general_ci" => Collation::Utf8Mb4GeneralCi,
        "utf8_unicode_ci" | "utf8mb4_unicode_ci" => Collation::Utf8Mb4UnicodeCi,
        "utf8mb4_0900_ai_ci" => Collation::Utf8Mb40900AiCi,
        "utf8mb4_0900_bin" => Collation::Utf8Mb40900Bin,
        "latin1_bin" => Collation::Latin1Bin,
        "gbk_bin" => Collation::GbkBin,
        "gbk_chinese_ci" => Collation::GbkChineseCi,
        "gb18030_bin" => Collation::Gb18030Bin,
        "gb18030_chinese_ci" => Collation::Gb18030ChineseCi,
        _ => bail!("unsupported TiDB collation {name:?}"),
    })
}
