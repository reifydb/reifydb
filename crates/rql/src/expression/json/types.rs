// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{expression::constant::TypeExpression, internal};
use reifydb_value::{
	error::ValueError,
	value::{
		constraint::{Constraint, bytes::FieldBytes, precision::Precision, scale::Scale},
		value_type::ValueType,
	},
};

pub(crate) fn type_name(ty: &ValueType) -> String {
	match ty.precision() {
		Some(_) => ty.to_string(),
		None => format!("{:?}", ty),
	}
}

pub(crate) fn cast_type_name(to: &TypeExpression) -> String {
	match &to.constraint {
		Some(Constraint::BytesMax(max)) => format!("{}({})", type_name(&to.ty), usize::from(*max)),
		_ => type_name(&to.ty),
	}
}

pub(crate) fn parse_cast_type(s: &str) -> Result<(ValueType, Option<Constraint>), ValueError> {
	let lower = s.to_lowercase();
	let sized = lower.strip_suffix(')').and_then(|rest| rest.split_once('('));
	if let Some((name @ ("utf8" | "blob"), bytes)) = sized {
		let max = bytes
			.trim()
			.parse::<u32>()
			.map_err(|_| ValueError(Box::new(internal!("Invalid type parameter: {}", s))))?;
		let ty = if name == "utf8" {
			ValueType::Utf8
		} else {
			ValueType::Blob
		};
		return Ok((ty, Some(Constraint::BytesMax(FieldBytes::new(max)))));
	}
	Ok((parse_type(s)?, None))
}

fn parse_family_type(s: &str) -> Result<Option<ValueType>, ValueError> {
	let Some((name, params)) = s.strip_suffix(')').and_then(|rest| rest.split_once('(')) else {
		return Ok(None);
	};
	let param = |text: &str| -> Result<u8, ValueError> {
		text.trim().parse::<u8>().map_err(|_| ValueError(Box::new(internal!("Invalid type parameter: {}", s))))
	};
	Ok(match (name, params.split_once(',')) {
		("decimal", Some((p, sc))) => {
			let precision = Precision::try_new(param(p)?)?;
			Some(ValueType::decimal(precision, Scale::try_new_with_precision(param(sc)?, precision)?))
		}
		_ => None,
	})
}

pub(crate) fn parse_type(s: &str) -> Result<ValueType, ValueError> {
	if let Some(ty) = parse_family_type(&s.to_lowercase())? {
		return Ok(ty);
	}
	let ty = match s.to_lowercase().as_str() {
		"boolean" => ValueType::Boolean,
		"bool" => ValueType::Boolean,
		"int1" => ValueType::Int1,
		"int2" => ValueType::Int2,
		"int4" => ValueType::Int4,
		"int8" => ValueType::Int8,
		"int128" => ValueType::Int128,
		"int32" => ValueType::Int4,
		"int64" => ValueType::Int8,
		"uint1" => ValueType::Uint1,
		"uint2" => ValueType::Uint2,
		"uint4" => ValueType::Uint4,
		"uint8" => ValueType::Uint8,
		"uint128" => ValueType::Uint128,
		"float4" => ValueType::Float4,
		"float8" => ValueType::Float8,
		"float32" => ValueType::Float4,
		"float64" => ValueType::Float8,
		"utf8" => ValueType::Utf8,
		"string" => ValueType::Utf8,
		"text" => ValueType::Utf8,
		"blob" => ValueType::Blob,
		"uuid4" => ValueType::Uuid4,
		"uuid7" => ValueType::Uuid7,
		"date" => ValueType::Date,
		"time" => ValueType::Time,
		"datetime" => ValueType::DateTime,
		"duration" => ValueType::Duration,
		"identityid" => ValueType::IdentityId,
		"decimal" => ValueType::DECIMAL,
		_ => {
			return Err(ValueError(Box::new(internal!("Unknown type: {}", s))));
		}
	};

	Ok(ty)
}
