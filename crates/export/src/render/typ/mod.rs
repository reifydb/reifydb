// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	constraint::{Constraint, TypeConstraint},
	value_type::ValueType,
};

use crate::{error::ExportError, model::NameResolver};

pub struct RenderedColumnType {
	pub type_text: String,
	pub dictionary: Option<String>,
}

pub fn render_column_type(
	constraint: &TypeConstraint,
	resolver: &NameResolver,
	object: &str,
) -> Result<RenderedColumnType, ExportError> {
	match constraint.constraint() {
		Some(Constraint::Dictionary(dict_id, _)) => {
			let id = dict_id.to_u64();
			let resolved = resolver.dictionary(id).ok_or_else(|| ExportError::UnresolvedReference {
				kind: "dictionary",
				id,
				object: object.to_string(),
			})?;
			Ok(RenderedColumnType {
				type_text: render_value_type(&resolved.value_type, object)?,
				dictionary: Some(resolved.qualified_name.clone()),
			})
		}
		Some(Constraint::SumType(sum_id)) => {
			let id = sum_id.to_u64();
			let resolved = resolver.sumtype(id).ok_or_else(|| ExportError::UnresolvedReference {
				kind: "sumtype",
				id,
				object: object.to_string(),
			})?;
			Ok(RenderedColumnType {
				type_text: resolved.qualified_name.clone(),
				dictionary: None,
			})
		}
		Some(Constraint::BytesMax(max)) => {
			let base = render_value_type(constraint.get_type().inner_type(), object)?;
			Ok(RenderedColumnType {
				type_text: wrap_option(&constraint.get_type(), format!("{}({})", base, max)),
				dictionary: None,
			})
		}
		None => Ok(RenderedColumnType {
			type_text: render_value_type(&constraint.get_type(), object)?,
			dictionary: None,
		}),
	}
}

fn wrap_option(ty: &ValueType, text: String) -> String {
	match ty {
		ValueType::Option(_) => format!("option({})", text),
		_ => text,
	}
}

pub fn render_value_type(ty: &ValueType, object: &str) -> Result<String, ExportError> {
	let text = match ty {
		ValueType::Bool => "bool".to_string(),
		ValueType::Float32 => "float32".to_string(),
		ValueType::Float64 => "float64".to_string(),
		ValueType::Int1 => "int1".to_string(),
		ValueType::Int16 => "int16".to_string(),
		ValueType::Int32 => "int32".to_string(),
		ValueType::Int64 => "int64".to_string(),
		ValueType::Int128 => "int128".to_string(),
		ValueType::Uint1 => "uint1".to_string(),
		ValueType::Uint16 => "uint16".to_string(),
		ValueType::Uint32 => "uint32".to_string(),
		ValueType::Uint64 => "uint64".to_string(),
		ValueType::Uint128 => "uint128".to_string(),
		ValueType::Utf8 => "utf8".to_string(),
		ValueType::Date => "date".to_string(),
		ValueType::DateTime => "datetime".to_string(),
		ValueType::Time => "time".to_string(),
		ValueType::Duration => "duration".to_string(),
		ValueType::IdentityId => "identityid".to_string(),
		ValueType::Uuid4 => "uuid4".to_string(),
		ValueType::Uuid7 => "uuid7".to_string(),
		ValueType::Blob => "blob".to_string(),
		ValueType::Decimal {
			..
		} if *ty == ValueType::DECIMAL => "decimal".to_string(),
		ValueType::Decimal {
			precision,
			scale,
		} => format!("decimal({},{})", precision, scale),
		ValueType::Option(inner) => format!("option({})", render_value_type(inner, object)?),
		ValueType::Any
		| ValueType::DictionaryId
		| ValueType::List(_)
		| ValueType::Record(_)
		| ValueType::Tuple(_)
		| ValueType::Digest {
			..
		}
		| ValueType::Enum(_) => {
			return Err(ExportError::UnsupportedType {
				object: object.to_string(),
				value_type: format!("{}", ty),
			});
		}
	};
	Ok(text)
}

#[cfg(test)]
mod tests;
