use std::borrow::Cow;

use bigdecimal::BigDecimal;
use serde::{Deserialize, Serialize};
use sqlx_core::decode::Decode;
use sqlx_core::encode::{Encode, IsNull};
use sqlx_core::error::BoxDynError;
use sqlx_core::types::{Json, Type};
use uuid::Uuid;

use crate::database::WasiDb;
use crate::transport::SqlValue;
use crate::type_info::{WasiDataType, WasiTypeInfo};
use crate::value::WasiValueRef;

fn decode_err(msg: impl Into<String>) -> BoxDynError {
    msg.into().into()
}

// --- bool ---

impl Type<WasiDb> for bool {
    fn type_info() -> WasiTypeInfo {
        WasiTypeInfo(WasiDataType::Bool)
    }

    fn compatible(ty: &WasiTypeInfo) -> bool {
        matches!(ty.0, WasiDataType::Bool | WasiDataType::Int64 | WasiDataType::Null)
    }
}

impl Encode<'_, WasiDb> for bool {
    fn encode_by_ref(&self, buf: &mut Vec<SqlValue>) -> Result<IsNull, BoxDynError> {
        buf.push(SqlValue::Integer(i64::from(*self)));
        Ok(IsNull::No)
    }
}

impl Decode<'_, WasiDb> for bool {
    fn decode(value: WasiValueRef<'_>) -> Result<Self, BoxDynError> {
        match value.as_sql_value() {
            SqlValue::Integer(v) => Ok(*v != 0),
            SqlValue::Text(s) => match s.as_str() {
                "1" | "true" | "TRUE" => Ok(true),
                "0" | "false" | "FALSE" => Ok(false),
                _ => Err(decode_err(format!("cannot decode bool from text `{s}`"))),
            },
            other => Err(decode_err(format!("cannot decode bool from {other:?}"))),
        }
    }
}

// --- signed & unsigned integers ---

macro_rules! impl_int {
    ($($ty:ty),+) => { $(
        impl Type<WasiDb> for $ty {
            fn type_info() -> WasiTypeInfo {
                WasiTypeInfo(WasiDataType::Int64)
            }

            fn compatible(ty: &WasiTypeInfo) -> bool {
                matches!(ty.0, WasiDataType::Int64 | WasiDataType::Bool | WasiDataType::Null)
            }
        }

        impl Encode<'_, WasiDb> for $ty {
            fn encode_by_ref(&self, buf: &mut Vec<SqlValue>) -> Result<IsNull, BoxDynError> {
                buf.push(SqlValue::Integer(i64::from(*self)));
                Ok(IsNull::No)
            }
        }

        impl Decode<'_, WasiDb> for $ty {
            fn decode(value: WasiValueRef<'_>) -> Result<Self, BoxDynError> {
                match value.as_sql_value() {
                    SqlValue::Integer(v) => Ok(Self::try_from(*v)?),
                    other => Err(decode_err(format!(
                        "cannot decode {} from {other:?}",
                        std::any::type_name::<Self>()
                    ))),
                }
            }
        }
    )+ };
}

impl_int!(i8, i16, i32, i64, u8, u16, u32);

// --- floats ---

impl Type<WasiDb> for f32 {
    fn type_info() -> WasiTypeInfo {
        WasiTypeInfo(WasiDataType::Float)
    }

    fn compatible(ty: &WasiTypeInfo) -> bool {
        matches!(ty.0, WasiDataType::Float | WasiDataType::Int64 | WasiDataType::Null)
    }
}

impl Encode<'_, WasiDb> for f32 {
    fn encode_by_ref(&self, buf: &mut Vec<SqlValue>) -> Result<IsNull, BoxDynError> {
        buf.push(SqlValue::Real(f64::from(*self)));
        Ok(IsNull::No)
    }
}

impl Decode<'_, WasiDb> for f32 {
    fn decode(value: WasiValueRef<'_>) -> Result<Self, BoxDynError> {
        match value.as_sql_value() {
            SqlValue::Real(v) => Ok(*v as Self),
            SqlValue::Integer(v) => Ok(*v as Self),
            other => Err(decode_err(format!("cannot decode f32 from {other:?}"))),
        }
    }
}

impl Type<WasiDb> for f64 {
    fn type_info() -> WasiTypeInfo {
        WasiTypeInfo(WasiDataType::Float)
    }

    fn compatible(ty: &WasiTypeInfo) -> bool {
        matches!(ty.0, WasiDataType::Float | WasiDataType::Int64 | WasiDataType::Null)
    }
}

impl Encode<'_, WasiDb> for f64 {
    fn encode_by_ref(&self, buf: &mut Vec<SqlValue>) -> Result<IsNull, BoxDynError> {
        buf.push(SqlValue::Real(*self));
        Ok(IsNull::No)
    }
}

impl Decode<'_, WasiDb> for f64 {
    fn decode(value: WasiValueRef<'_>) -> Result<Self, BoxDynError> {
        match value.as_sql_value() {
            SqlValue::Real(v) => Ok(*v),
            SqlValue::Integer(v) => Ok(*v as Self),
            other => Err(decode_err(format!("cannot decode f64 from {other:?}"))),
        }
    }
}

// --- strings ---

impl Type<WasiDb> for str {
    fn type_info() -> WasiTypeInfo {
        WasiTypeInfo(WasiDataType::Text)
    }

    fn compatible(ty: &WasiTypeInfo) -> bool {
        matches!(
            ty.0,
            WasiDataType::Text | WasiDataType::Blob | WasiDataType::Int64 | WasiDataType::Float | WasiDataType::Null
        )
    }
}

impl Encode<'_, WasiDb> for &str {
    fn encode_by_ref(&self, buf: &mut Vec<SqlValue>) -> Result<IsNull, BoxDynError> {
        buf.push(SqlValue::Text((*self).to_owned()));
        Ok(IsNull::No)
    }
}

impl<'r> Decode<'r, WasiDb> for &'r str {
    fn decode(value: WasiValueRef<'r>) -> Result<Self, BoxDynError> {
        match value.as_sql_value() {
            SqlValue::Text(s) => Ok(s.as_str()),
            SqlValue::Blob(b) => Ok(std::str::from_utf8(b)?),
            other => Err(decode_err(format!("cannot decode &str from {other:?}"))),
        }
    }
}

impl Type<WasiDb> for String {
    fn type_info() -> WasiTypeInfo {
        <str as Type<WasiDb>>::type_info()
    }

    fn compatible(ty: &WasiTypeInfo) -> bool {
        <str as Type<WasiDb>>::compatible(ty)
    }
}

impl Encode<'_, WasiDb> for String {
    fn encode_by_ref(&self, buf: &mut Vec<SqlValue>) -> Result<IsNull, BoxDynError> {
        buf.push(SqlValue::Text(self.clone()));
        Ok(IsNull::No)
    }
}

impl Decode<'_, WasiDb> for String {
    fn decode(value: WasiValueRef<'_>) -> Result<Self, BoxDynError> {
        match value.as_sql_value() {
            SqlValue::Text(s) => Ok(s.clone()),
            SqlValue::Blob(b) => Ok(Self::from_utf8(b.clone())?),
            SqlValue::Integer(v) => Ok(v.to_string()),
            SqlValue::Real(v) => Ok(v.to_string()),
            SqlValue::Null => Err(decode_err("cannot decode String from NULL")),
        }
    }
}

impl Encode<'_, WasiDb> for Cow<'_, str> {
    fn encode_by_ref(&self, buf: &mut Vec<SqlValue>) -> Result<IsNull, BoxDynError> {
        buf.push(SqlValue::Text(self.as_ref().to_owned()));
        Ok(IsNull::No)
    }
}

// --- blobs ---

impl Type<WasiDb> for [u8] {
    fn type_info() -> WasiTypeInfo {
        WasiTypeInfo(WasiDataType::Blob)
    }

    fn compatible(ty: &WasiTypeInfo) -> bool {
        matches!(ty.0, WasiDataType::Blob | WasiDataType::Text | WasiDataType::Null)
    }
}

impl Encode<'_, WasiDb> for &[u8] {
    fn encode_by_ref(&self, buf: &mut Vec<SqlValue>) -> Result<IsNull, BoxDynError> {
        buf.push(SqlValue::Blob(self.to_vec()));
        Ok(IsNull::No)
    }
}

impl<'r> Decode<'r, WasiDb> for &'r [u8] {
    fn decode(value: WasiValueRef<'r>) -> Result<Self, BoxDynError> {
        match value.as_sql_value() {
            SqlValue::Blob(b) => Ok(b.as_slice()),
            SqlValue::Text(s) => Ok(s.as_bytes()),
            other => Err(decode_err(format!("cannot decode &[u8] from {other:?}"))),
        }
    }
}

impl Type<WasiDb> for Vec<u8> {
    fn type_info() -> WasiTypeInfo {
        <[u8] as Type<WasiDb>>::type_info()
    }

    fn compatible(ty: &WasiTypeInfo) -> bool {
        <[u8] as Type<WasiDb>>::compatible(ty)
    }
}

impl Encode<'_, WasiDb> for Vec<u8> {
    fn encode_by_ref(&self, buf: &mut Vec<SqlValue>) -> Result<IsNull, BoxDynError> {
        buf.push(SqlValue::Blob(self.clone()));
        Ok(IsNull::No)
    }
}

impl Decode<'_, WasiDb> for Vec<u8> {
    fn decode(value: WasiValueRef<'_>) -> Result<Self, BoxDynError> {
        match value.as_sql_value() {
            SqlValue::Blob(b) => Ok(b.clone()),
            SqlValue::Text(s) => Ok(s.as_bytes().to_vec()),
            other => Err(decode_err(format!("cannot decode Vec<u8> from {other:?}"))),
        }
    }
}

// --- JSON ---
// `serde_json::Value` gets blanket `Type`/`Encode`/`Decode` from `sqlx_core` via `Json<T>`.

impl<T> Type<WasiDb> for Json<T> {
    fn type_info() -> WasiTypeInfo {
        WasiTypeInfo(WasiDataType::Text)
    }

    fn compatible(ty: &WasiTypeInfo) -> bool {
        matches!(ty.0, WasiDataType::Text | WasiDataType::Blob | WasiDataType::Null)
    }
}

impl<T: Serialize> Encode<'_, WasiDb> for Json<T> {
    fn encode_by_ref(&self, buf: &mut Vec<SqlValue>) -> Result<IsNull, BoxDynError> {
        buf.push(SqlValue::Text(serde_json::to_string(&self.0)?));
        Ok(IsNull::No)
    }
}

impl<'r, T: Deserialize<'r>> Decode<'r, WasiDb> for Json<T> {
    fn decode(value: WasiValueRef<'r>) -> Result<Self, BoxDynError> {
        let s = <&'r str as Decode<'r, WasiDb>>::decode(value)?;
        Ok(Self(serde_json::from_str(s)?))
    }
}

// --- UUID ---

impl Type<WasiDb> for Uuid {
    fn type_info() -> WasiTypeInfo {
        WasiTypeInfo(WasiDataType::Text)
    }

    fn compatible(ty: &WasiTypeInfo) -> bool {
        matches!(ty.0, WasiDataType::Text | WasiDataType::Blob | WasiDataType::Null)
    }
}

impl Encode<'_, WasiDb> for Uuid {
    fn encode_by_ref(&self, buf: &mut Vec<SqlValue>) -> Result<IsNull, BoxDynError> {
        buf.push(SqlValue::Text(self.to_string()));
        Ok(IsNull::No)
    }
}

impl Decode<'_, WasiDb> for Uuid {
    fn decode(value: WasiValueRef<'_>) -> Result<Self, BoxDynError> {
        match value.as_sql_value() {
            SqlValue::Text(s) => Ok(Self::parse_str(s)?),
            SqlValue::Blob(b) => Ok(Self::from_slice(b)?),
            other => Err(decode_err(format!("cannot decode Uuid from {other:?}"))),
        }
    }
}

// --- BigDecimal ---

impl Type<WasiDb> for BigDecimal {
    fn type_info() -> WasiTypeInfo {
        WasiTypeInfo(WasiDataType::Text)
    }

    fn compatible(ty: &WasiTypeInfo) -> bool {
        matches!(
            ty.0,
            WasiDataType::Text | WasiDataType::Int64 | WasiDataType::Float | WasiDataType::Null
        )
    }
}

impl Encode<'_, WasiDb> for BigDecimal {
    fn encode_by_ref(&self, buf: &mut Vec<SqlValue>) -> Result<IsNull, BoxDynError> {
        buf.push(SqlValue::Text(self.to_string()));
        Ok(IsNull::No)
    }
}

impl Decode<'_, WasiDb> for BigDecimal {
    fn decode(value: WasiValueRef<'_>) -> Result<Self, BoxDynError> {
        let s = String::decode(value)?;
        Ok(s.parse()?)
    }
}

sqlx_core::impl_encode_for_option!(WasiDb);
