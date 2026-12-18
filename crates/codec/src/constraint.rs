// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	constraint::{Constraint, TypeConstraint, bytes::FieldBytes},
	dictionary::DictionaryId,
	sumtype::SumTypeId,
	value_type::type_spec::TypeSpec,
};

use crate::{
	error::{DecodeError, EncodeError},
	reader::Reader,
	typeinfo::{decode_type_spec, decode_value_type, encode_type_spec, encode_value_type},
	writer::Writer,
};

pub fn encode_type_constraint_info(w: &mut Writer, tc: &TypeConstraint) -> Result<(), EncodeError> {
	encode_type_spec(
		w,
		&TypeSpec {
			value_type: tc.get_type(),
			optional: tc.is_optional(),
		},
	)?;
	encode_constraint_info(w, tc.constraint().as_ref())
}

pub fn decode_type_constraint_info(r: &mut Reader) -> Result<TypeConstraint, DecodeError> {
	let item = decode_type_spec(r)?;
	Ok(TypeConstraint::constrained(item.value_type, decode_constraint_info(r)?).optional_if(item.optional))
}

pub fn encode_constraint_info(w: &mut Writer, constraint: Option<&Constraint>) -> Result<(), EncodeError> {
	match constraint {
		None => w.u8(0),
		Some(Constraint::BytesMax(max)) => {
			w.u8(1);
			w.bytes(&max.bytes().to_le_bytes());
		}
		Some(Constraint::Dictionary(dict_id, id_type)) => {
			w.u8(3);
			w.bytes(&dict_id.to_u64().to_le_bytes());
			encode_value_type(w, id_type)?;
		}
		Some(Constraint::SumType(id)) => {
			w.u8(4);
			w.bytes(&id.to_u64().to_le_bytes());
		}
	}
	Ok(())
}

pub fn decode_constraint_info(r: &mut Reader) -> Result<Option<Constraint>, DecodeError> {
	Ok(match r.u8()? {
		0 => None,
		1 => Some(Constraint::BytesMax(FieldBytes::new(r.u32()?))),
		3 => {
			let dict_id = DictionaryId::from(r.u64()?);
			Some(Constraint::Dictionary(dict_id, decode_value_type(r)?))
		}
		4 => Some(Constraint::SumType(SumTypeId::from(r.u64()?))),
		other => return Err(DecodeError::InvalidData(format!("unknown constraint tag {other}"))),
	})
}
