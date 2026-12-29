// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::from_utf8;

use reifydb_value::value::{
	digest::Digest,
	value_type::{ValueType, interned::RecordFields, scalar::ScalarType, size::TypeSize, type_spec::TypeSpec},
};

use crate::{
	error::{DecodeError, EncodeError},
	reader::Reader,
	tag::{TypeTag, ValueKind},
	unscaled::{decode_params, family_type},
	writer::Writer,
};

pub fn encode_value_type(w: &mut Writer, ty: &ValueType) -> Result<(), EncodeError> {
	encode_node(w, ty, false)
}

pub fn encode_type_spec(w: &mut Writer, item: &TypeSpec) -> Result<(), EncodeError> {
	encode_node(w, &item.value_type, item.optional)
}

fn encode_node(w: &mut Writer, ty: &ValueType, optional: bool) -> Result<(), EncodeError> {
	w.nested(|w| {
		w.u8(TypeTag::new(ValueKind::of_type(ty), optional).byte());
		encode_type_children(w, ty)
	})
}

pub fn encode_type_children(w: &mut Writer, ty: &ValueType) -> Result<(), EncodeError> {
	match ty {
		ValueType::List(element) => encode_type_spec(w, element)?,
		ValueType::DictionaryId(decoded) => encode_type_spec(w, &TypeSpec::bare(decoded.value_type()))?,
		ValueType::Record(fields) => {
			let fields: &RecordFields = fields;
			w.bytes(&length_u16("record field count", fields.len())?.to_le_bytes());
			for (name, field_ty) in fields {
				let name_bytes = name.as_bytes();
				w.bytes(&length_u16("record field name length", name_bytes.len())?.to_le_bytes());
				w.bytes(name_bytes);
				encode_type_spec(w, field_ty)?;
			}
		}
		ValueType::Tuple(elements) => {
			let elements: &Vec<TypeSpec> = elements;
			w.bytes(&length_u16("tuple element count", elements.len())?.to_le_bytes());
			for element in elements {
				encode_type_spec(w, element)?;
			}
		}
		ValueType::Digest {
			inner,
			accuracy,
		} => {
			let inner = inner.ok_or_else(|| {
				EncodeError::UnsupportedType(
					"a digest of an untyped input cannot be encoded".to_string(),
				)
			})?;
			encode_digest_params(w, inner, *accuracy)?
		}
		ValueType::Decimal {
			precision,
			scale,
		} => {
			w.u8(precision.value());
			w.u8(scale.value());
		}
		ValueType::Enum(name) => {
			let name = name.as_str();
			let len = u16::try_from(name.len()).map_err(|_| {
				EncodeError::UnsupportedType(format!("enum name {name} is longer than 65535 bytes"))
			})?;
			w.bytes(&len.to_le_bytes());
			w.bytes(name.as_bytes());
		}
		_ => {}
	}
	Ok(())
}

pub(crate) fn length_u16(what: &str, length: usize) -> Result<u16, EncodeError> {
	u16::try_from(length)
		.map_err(|_| EncodeError::UnsupportedType(format!("{what} {length} is past the limit of {}", u16::MAX)))
}

pub fn encode_digest_params(w: &mut Writer, inner: ScalarType, accuracy: u32) -> Result<(), EncodeError> {
	Digest::new(inner, accuracy).map_err(|error| EncodeError::UnsupportedType(error.to_string()))?;
	w.u8(ValueKind::of_type(&inner.value_type()).byte());
	w.bytes(&accuracy.to_le_bytes());
	Ok(())
}

pub fn decode_digest_params(r: &mut Reader) -> Result<(ScalarType, u32), DecodeError> {
	let tag = TypeTag::from_byte(r.u8()?)?;
	if tag.optional() {
		return Err(DecodeError::InvalidData(format!(
			"digest inner type byte 0x{:02X} is optional",
			tag.byte()
		)));
	}
	let inner = scalar_type(&tag.to_type()?)?;
	let accuracy = r.u32()?;
	Digest::new(inner, accuracy)
		.map_err(|error| DecodeError::InvalidData(format!("invalid digest type: {error}")))?;
	Ok((inner, accuracy))
}

pub(crate) fn scalar_type(ty: &ValueType) -> Result<ScalarType, DecodeError> {
	ScalarType::try_from(ty).map_err(|error| DecodeError::InvalidData(error.to_string()))
}

pub fn decode_scalar_type(r: &mut Reader) -> Result<ScalarType, DecodeError> {
	scalar_type(&decode_value_type(r)?)
}

pub fn decode_value_type(r: &mut Reader) -> Result<ValueType, DecodeError> {
	let item = decode_type_spec(r)?;
	if item.optional {
		return Err(DecodeError::InvalidData(format!("type {item} is optional where a bare type is expected")));
	}
	Ok(item.value_type)
}

pub fn decode_type_spec(r: &mut Reader) -> Result<TypeSpec, DecodeError> {
	r.nested(decode_type_spec_body)
}

fn decode_type_spec_body(r: &mut Reader) -> Result<TypeSpec, DecodeError> {
	let first = r.u8()?;
	let tag = TypeTag::from_byte(first)?;
	Ok(TypeSpec {
		value_type: decode_type_children(r, tag)?,
		optional: tag.optional(),
	})
}

pub fn decode_type_children(r: &mut Reader, tag: TypeTag) -> Result<ValueType, DecodeError> {
	let kind = tag.kind().ok_or(DecodeError::UnknownTypeCode(tag.byte()))?;
	let value_type = match kind {
		ValueKind::List => ValueType::list(decode_type_spec(r)?),
		ValueKind::DictionaryId => ValueType::DictionaryId(decode_scalar_type(r)?),
		ValueKind::Record => {
			let count = r.u16()?;
			r.check_type_size(TypeSize::of_elements(count as usize).bytes())?;
			let mut size = 0;
			let mut fields = Vec::with_capacity((count as usize).min(r.remaining()));
			for _ in 0..count {
				let name_len = r.u16()? as usize;
				let name = from_utf8(r.take(name_len)?)
					.map_err(|e| {
						DecodeError::InvalidData(format!(
							"invalid UTF-8 in record field name: {e}"
						))
					})?
					.to_string();
				r.check_type_name(&name)?;
				size += TypeSize::of_fields([name.as_str()]).bytes();
				r.check_type_size(size)?;
				fields.push((name, decode_type_spec(r)?));
			}
			ValueType::record(fields)
		}
		ValueKind::Tuple => {
			let count = r.u16()?;
			r.check_type_size(TypeSize::of_elements(count as usize).bytes())?;
			let mut elements = Vec::with_capacity((count as usize).min(r.remaining()));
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
			r.check_type_name(&name)?;
			ValueType::enum_named(name)
		}
		_ => tag.to_type()?,
	};
	Ok(value_type)
}
