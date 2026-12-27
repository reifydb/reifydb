// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use crate::value::{
	constraint::{precision::Precision, scale::Scale},
	value_type::{ValueType, field::FieldType, name_length::TypeNameLength, type_spec::TypeSpec},
};

impl FromStr for FieldType {
	type Err = ();

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		let item = parse_item(s)?;
		Ok(FieldType {
			optional: item.optional,
			..FieldType::from(item.value_type)
		})
	}
}

fn parse_item(s: &str) -> Result<TypeSpec, ()> {
	match strip_option(s.trim()) {
		Some(inner) => ValueType::from_str(inner).map(TypeSpec::optional),
		None => ValueType::from_str(s).map(TypeSpec::bare),
	}
}

fn strip_option(s: &str) -> Option<&str> {
	let upper = s.to_uppercase();
	if upper.starts_with("OPTION<") && upper.ends_with('>') {
		return Some(s[7..s.len() - 1].trim());
	}
	if upper.starts_with("OPTION(") && upper.ends_with(')') {
		return Some(s[7..s.len() - 1].trim());
	}
	None
}

impl FromStr for ValueType {
	type Err = ();

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		let upper = s.to_uppercase();

		if strip_option(s.trim()).is_some() {
			return Err(());
		}
		if let Some((name, args)) = s.strip_suffix(')').and_then(|rest| rest.split_once('(')) {
			return parse_composite(name.trim(), &split_top_level(args));
		}
		match upper.as_str() {
			"BOOL" | "BOOLEAN" => Ok(ValueType::Bool),
			"FLOAT32" => Ok(ValueType::Float32),
			"FLOAT64" => Ok(ValueType::Float64),
			"INT8" => Ok(ValueType::Int8),
			"INT16" => Ok(ValueType::Int16),
			"INT32" => Ok(ValueType::Int32),
			"INT64" => Ok(ValueType::Int64),
			"INT128" => Ok(ValueType::Int128),
			"UTF8" | "TEXT" => Ok(ValueType::Utf8),
			"UINT8" => Ok(ValueType::Uint8),
			"UINT16" => Ok(ValueType::Uint16),
			"UINT32" => Ok(ValueType::Uint32),
			"UINT64" => Ok(ValueType::Uint64),
			"UINT128" => Ok(ValueType::Uint128),
			"DATE" => Ok(ValueType::Date),
			"DATETIME" => Ok(ValueType::DateTime),
			"TIME" => Ok(ValueType::Time),
			"DURATION" | "INTERVAL" => Ok(ValueType::Duration),
			"IDENTITYID" | "IDENTITY_ID" => Ok(ValueType::IdentityId),
			"UUID4" => Ok(ValueType::Uuid4),
			"UUID7" => Ok(ValueType::Uuid7),
			"BLOB" => Ok(ValueType::Blob),
			"DECIMAL" => Ok(ValueType::DECIMAL),
			"ANY" => Ok(ValueType::Any),
			_ => Err(()),
		}
	}
}

fn parse_composite(name: &str, args: &[&str]) -> Result<ValueType, ()> {
	match (name.to_uppercase().as_str(), args) {
		("LIST", [inner]) => Ok(ValueType::list(parse_item(inner)?)),
		("DICTIONARYID" | "DICTIONARY_ID", [inner]) => Ok(ValueType::dictionary_id(parse_item(inner)?)),
		("DECIMAL", [precision, scale]) => {
			let precision = Precision::try_new(precision.parse().map_err(|_| ())?).map_err(|_| ())?;
			let scale = Scale::try_new_with_precision(scale.parse().map_err(|_| ())?, precision)
				.map_err(|_| ())?;
			Ok(ValueType::decimal(precision, scale))
		}
		("ENUM", [name]) => Ok(ValueType::enum_named(parse_name(name)?)),
		("TUPLE", types) => {
			types.iter().map(|ty| parse_item(ty)).collect::<Result<_, _>>().map(ValueType::tuple)
		}
		("RECORD", fields) => fields
			.iter()
			.map(|field| {
				let (name, ty) = field.split_once(':').ok_or(())?;
				Ok((parse_name(name.trim())?, parse_item(ty.trim())?))
			})
			.collect::<Result<_, _>>()
			.map(ValueType::record),
		("DIGEST", [inner, accuracy]) => {
			Ok(ValueType::digest(ValueType::from_str(inner)?, parse_accuracy(accuracy)?))
		}
		_ => Err(()),
	}
}

fn parse_name(name: &str) -> Result<String, ()> {
	match TypeNameLength::of(name) <= TypeNameLength::MAX {
		true => Ok(name.to_string()),
		false => Err(()),
	}
}

fn parse_accuracy(text: &str) -> Result<u32, ()> {
	let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
	if fraction.len() > 6 || !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
		return Err(());
	}
	let whole: u32 = whole.parse().map_err(|_| ())?;
	let fraction: u32 = format!("{fraction:0<6}").parse().map_err(|_| ())?;
	whole.checked_mul(1_000_000).and_then(|whole| whole.checked_add(fraction)).ok_or(())
}

fn split_top_level(args: &str) -> Vec<&str> {
	if args.trim().is_empty() {
		return Vec::new();
	}
	let mut parts = Vec::new();
	let mut depth = 0usize;
	let mut start = 0;
	for (index, character) in args.char_indices() {
		match character {
			'(' => depth += 1,
			')' => depth = depth.saturating_sub(1),
			',' if depth == 0 => {
				parts.push(args[start..index].trim());
				start = index + 1;
			}
			_ => {}
		}
	}
	parts.push(args[start..].trim());
	parts
}
