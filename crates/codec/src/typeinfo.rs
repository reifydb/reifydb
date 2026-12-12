// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::from_utf8;

use reifydb_value::value::{
	digest::Digest,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::{
	error::{DecodeError, EncodeError},
	reader::Reader,
	tag::{TypeTag, ValueKind},
	unscaled::{decode_params, family_type},
};

pub fn encode_value_type(ty: &ValueType, buf: &mut Vec<u8>) -> Result<(), EncodeError> {
	encode_node(ty, false, buf)
}

pub fn encode_type_spec(item: &TypeSpec, buf: &mut Vec<u8>) -> Result<(), EncodeError> {
	encode_node(&item.value_type, item.optional, buf)
}

fn encode_node(ty: &ValueType, optional: bool, buf: &mut Vec<u8>) -> Result<(), EncodeError> {
	buf.push(TypeTag::new(ValueKind::of_type(ty), optional).byte());
	encode_type_children(ty, buf)
}

pub fn encode_type_children(ty: &ValueType, buf: &mut Vec<u8>) -> Result<(), EncodeError> {
	match ty {
		ValueType::List(element) | ValueType::DictionaryId(element) => encode_type_spec(&element.spec(), buf)?,
		ValueType::Record(fields) => {
			let fields = fields.fields();
			buf.extend_from_slice(&(fields.len() as u16).to_le_bytes());
			for (name, field_ty) in fields {
				let name_bytes = name.as_bytes();
				buf.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
				buf.extend_from_slice(name_bytes);
				encode_type_spec(field_ty, buf)?;
			}
		}
		ValueType::Tuple(elements) => {
			let elements = elements.elements();
			buf.extend_from_slice(&(elements.len() as u16).to_le_bytes());
			for element in elements {
				encode_type_spec(element, buf)?;
			}
		}
		ValueType::Digest {
			inner,
			accuracy,
		} => encode_digest_params(&inner.spec().value_type, *accuracy, buf)?,
		ValueType::Decimal {
			precision,
			scale,
		} => {
			buf.push(precision.value());
			buf.push(scale.value());
		}
		ValueType::Enum(name) => {
			let name = name.name();
			let len = u16::try_from(name.len()).map_err(|_| {
				EncodeError::UnsupportedType(format!("enum name {name} is longer than 65535 bytes"))
			})?;
			buf.extend_from_slice(&len.to_le_bytes());
			buf.extend_from_slice(name.as_bytes());
		}
		_ => {}
	}
	Ok(())
}

pub fn encode_digest_params(inner: &ValueType, accuracy: u32, buf: &mut Vec<u8>) -> Result<(), EncodeError> {
	Digest::new(*inner, accuracy).map_err(|error| EncodeError::UnsupportedType(error.to_string()))?;
	buf.push(ValueKind::of_type(inner).byte());
	buf.extend_from_slice(&accuracy.to_le_bytes());
	Ok(())
}

pub fn decode_digest_params(r: &mut Reader) -> Result<(ValueType, u32), DecodeError> {
	let tag = TypeTag::from_byte(r.u8()?)?;
	if tag.optional() {
		return Err(DecodeError::InvalidData(format!(
			"digest inner type byte 0x{:02X} is optional",
			tag.byte()
		)));
	}
	let inner = tag.to_type()?;
	let accuracy = r.u32()?;
	Digest::new(inner, accuracy)
		.map_err(|error| DecodeError::InvalidData(format!("invalid digest type: {error}")))?;
	Ok((inner, accuracy))
}

pub fn decode_value_type(r: &mut Reader) -> Result<ValueType, DecodeError> {
	let item = decode_type_spec(r)?;
	if item.optional {
		return Err(DecodeError::InvalidData(format!("type {item} is optional where a bare type is expected")));
	}
	Ok(item.value_type)
}

pub fn decode_type_spec(r: &mut Reader) -> Result<TypeSpec, DecodeError> {
	let first = r.u8()?;
	let tag = TypeTag::from_byte(first)?;
	Ok(TypeSpec {
		value_type: decode_type_children(tag, r)?,
		optional: tag.optional(),
	})
}

pub fn decode_type_children(tag: TypeTag, r: &mut Reader) -> Result<ValueType, DecodeError> {
	let kind = tag.kind().ok_or(DecodeError::UnknownTypeCode(tag.byte()))?;
	let value_type = match kind {
		ValueKind::List => ValueType::list(decode_type_spec(r)?),
		ValueKind::DictionaryId => ValueType::dictionary_id(decode_type_spec(r)?),
		ValueKind::Record => {
			let count = r.u16()?;
			let mut fields = Vec::with_capacity(count as usize);
			for _ in 0..count {
				let name_len = r.u16()? as usize;
				let name = from_utf8(r.take(name_len)?)
					.map_err(|e| {
						DecodeError::InvalidData(format!(
							"invalid UTF-8 in record field name: {e}"
						))
					})?
					.to_string();
				fields.push((name, decode_type_spec(r)?));
			}
			ValueType::record(fields)
		}
		ValueKind::Tuple => {
			let count = r.u16()?;
			let mut elements = Vec::with_capacity(count as usize);
			for _ in 0..count {
				elements.push(decode_type_spec(r)?);
			}
			ValueType::tuple(elements)
		}
		ValueKind::Digest => {
			let (inner, accuracy) = decode_digest_params(r)?;
			ValueType::digest(inner, accuracy)
		}
		ValueKind::Decimal => {
			let precision = r.u8()?;
			let (precision, scale) = decode_params(precision, r.u8()?)?;
			family_type(kind, precision, scale)?
		}
		ValueKind::Enum => {
			let name_len = r.u16()? as usize;
			let name = from_utf8(r.take(name_len)?)
				.map_err(|e| DecodeError::InvalidData(format!("invalid UTF-8 in enum name: {e}")))?
				.to_string();
			ValueType::enum_named(name)
		}
		_ => tag.to_type()?,
	};
	Ok(value_type)
}
