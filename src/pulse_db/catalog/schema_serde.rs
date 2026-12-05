//! Serde helpers storing Arrow schemas as hex-encoded Arrow IPC stream bytes.

use arrow::datatypes::SchemaRef;
use serde::{de::Error as _, Deserialize, Deserializer, Serializer};

use crate::pkg::arrow_ipc::{decode_schema, encode_schema};

pub fn serialize<S: Serializer>(schema: &SchemaRef, s: S) -> Result<S::Ok, S::Error> {
    let bytes = encode_schema(schema).map_err(serde::ser::Error::custom)?;
    s.serialize_str(&to_hex(&bytes))
}

pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<SchemaRef, D::Error> {
    let hex = String::deserialize(d)?;
    let bytes = from_hex(&hex).map_err(D::Error::custom)?;
    decode_schema(&bytes).map_err(D::Error::custom)
}

pub mod option {
    use super::*;

    pub fn serialize<S: Serializer>(schema: &Option<SchemaRef>, s: S) -> Result<S::Ok, S::Error> {
        match schema {
            Some(schema) => super::serialize(schema, s),
            None => s.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<SchemaRef>, D::Error> {
        match Option::<String>::deserialize(d)? {
            None => Ok(None),
            Some(hex) => {
                let bytes = from_hex(&hex).map_err(D::Error::custom)?;
                decode_schema(&bytes).map(Some).map_err(D::Error::custom)
            }
        }
    }
}

fn to_hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(DIGITS[(b >> 4) as usize] as char);
        out.push(DIGITS[(b & 0x0f) as usize] as char);
    }
    out
}

fn from_hex(hex: &str) -> Result<Vec<u8>, String> {
    if !hex.len().is_multiple_of(2) {
        return Err("hex schema has odd length".to_string());
    }
    hex.as_bytes()
        .chunks(2)
        .map(|pair| {
            let s = std::str::from_utf8(pair).map_err(|e| e.to_string())?;
            u8::from_str_radix(s, 16).map_err(|e| format!("invalid hex schema: {e}"))
        })
        .collect()
}
