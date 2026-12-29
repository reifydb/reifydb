// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	fragment::Fragment,
	value::{
		constraint::{precision::Precision, scale::Scale},
		digest::Digest,
		value_type::{
			ValueType, name_length::TypeNameLength, scalar::ScalarType, size::TypeSize, type_spec::TypeSpec,
		},
	},
};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as DeError, ser::Error as SerError};
use serde_json::{Map, Value as JsonValue};

const ID: &str = "id";
const UNDERLYING: &str = "underlying";
const NAME: &str = "name";
const TYPE: &str = "type";
const ACCURACY: &str = "accuracy";
const PRECISION: &str = "precision";
const SCALE: &str = "scale";
const ENUM: &str = "enum";

#[derive(Debug, Clone, PartialEq)]
pub struct WireValueType(pub TypeSpec);

impl From<TypeSpec> for WireValueType {
	fn from(ty: TypeSpec) -> Self {
		Self(ty)
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct WireColumnType {
	pub type_spec: TypeSpec,
}

impl From<WireValueType> for TypeSpec {
	fn from(wire: WireValueType) -> Self {
		wire.0
	}
}

fn scalar_id(ty: &ValueType) -> Option<&'static str> {
	Some(match ty {
		ValueType::Bool => "Bool",
		ValueType::Float32 => "Float32",
		ValueType::Float64 => "Float64",
		ValueType::Int8 => "Int8",
		ValueType::Int16 => "Int16",
		ValueType::Int32 => "Int32",
		ValueType::Int64 => "Int64",
		ValueType::Int128 => "Int128",
		ValueType::Utf8 => "Utf8",
		ValueType::Uint8 => "Uint8",
		ValueType::Uint16 => "Uint16",
		ValueType::Uint32 => "Uint32",
		ValueType::Uint64 => "Uint64",
		ValueType::Uint128 => "Uint128",
		ValueType::Date => "Date",
		ValueType::DateTime => "DateTime",
		ValueType::Time => "Time",
		ValueType::Duration => "Duration",
		ValueType::IdentityId => "IdentityId",
		ValueType::Uuid4 => "Uuid4",
		ValueType::Uuid7 => "Uuid7",
		ValueType::Blob => "Blob",
		ValueType::Any => "Any",
		ValueType::Decimal {
			..
		}
		| ValueType::DictionaryId(_)
		| ValueType::Enum(_)
		| ValueType::List(_)
		| ValueType::Record(_)
		| ValueType::Tuple(_)
		| ValueType::Digest {
			..
		} => {
			return None;
		}
	})
}

fn scalar_from_id(id: &str) -> Option<ValueType> {
	Some(match id {
		"Bool" => ValueType::Bool,
		"Float32" => ValueType::Float32,
		"Float64" => ValueType::Float64,
		"Int8" => ValueType::Int8,
		"Int16" => ValueType::Int16,
		"Int32" => ValueType::Int32,
		"Int64" => ValueType::Int64,
		"Int128" => ValueType::Int128,
		"Utf8" => ValueType::Utf8,
		"Uint8" => ValueType::Uint8,
		"Uint16" => ValueType::Uint16,
		"Uint32" => ValueType::Uint32,
		"Uint64" => ValueType::Uint64,
		"Uint128" => ValueType::Uint128,
		"Date" => ValueType::Date,
		"DateTime" => ValueType::DateTime,
		"Time" => ValueType::Time,
		"Duration" => ValueType::Duration,
		"IdentityId" => ValueType::IdentityId,
		"Uuid4" => ValueType::Uuid4,
		"Uuid7" => ValueType::Uuid7,
		"Blob" => ValueType::Blob,
		"Any" => ValueType::Any,
		_ => return None,
	})
}

fn family_descriptor(id: &str, precision: Precision, scale: Option<Scale>) -> JsonValue {
	let mut object = Map::new();
	object.insert(ID.to_string(), JsonValue::String(id.to_string()));
	object.insert(PRECISION.to_string(), JsonValue::from(precision.value()));
	if let Some(scale) = scale {
		object.insert(SCALE.to_string(), JsonValue::from(scale.value()));
	}
	JsonValue::Object(object)
}

fn family_param(object: &Map<String, JsonValue>, key: &str, default: u8, value: &JsonValue) -> Result<u8, String> {
	match object.get(key) {
		None => Ok(default),
		Some(param) => param
			.as_u64()
			.and_then(|param| u8::try_from(param).ok())
			.ok_or_else(|| format!("`{key}` must be an unsigned 8-bit integer: {value}")),
	}
}

fn family_precision(
	object: &Map<String, JsonValue>,
	default: Precision,
	value: &JsonValue,
) -> Result<Precision, String> {
	let precision = family_param(object, PRECISION, default.value(), value)?;
	Precision::try_new(precision).map_err(|error| format!("invalid `{PRECISION}` {precision}: {error}"))
}

fn descriptor(id: &str, underlying: Option<JsonValue>) -> JsonValue {
	let mut object = Map::new();
	object.insert(ID.to_string(), JsonValue::String(id.to_string()));
	if let Some(underlying) = underlying {
		object.insert(UNDERLYING.to_string(), underlying);
	}
	JsonValue::Object(object)
}

pub fn to_json(item: &TypeSpec) -> JsonValue {
	match item.optional {
		true => descriptor("Option", Some(value_type_json(&item.value_type))),
		false => value_type_json(&item.value_type),
	}
}

fn value_type_json(ty: &ValueType) -> JsonValue {
	if let Some(id) = scalar_id(ty) {
		return descriptor(id, None);
	}
	match ty {
		ValueType::Decimal {
			precision,
			scale,
		} => family_descriptor("Decimal", *precision, Some(*scale)),
		ValueType::Enum(name) => {
			let mut object = Map::new();
			object.insert(ID.to_string(), JsonValue::String("Enum".to_string()));
			object.insert(ENUM.to_string(), JsonValue::String(name.as_str().to_string()));
			JsonValue::Object(object)
		}
		ValueType::List(inner) => descriptor("List", Some(to_json(inner))),
		ValueType::DictionaryId(decoded) => {
			descriptor("DictionaryId", Some(value_type_json(&decoded.value_type())))
		}
		ValueType::Tuple(members) => {
			descriptor("Tuple", Some(JsonValue::Array(members.iter().map(to_json).collect())))
		}
		ValueType::Record(fields) => {
			let entries = fields
				.iter()
				.map(|(name, ty)| {
					let mut field = Map::new();
					field.insert(NAME.to_string(), JsonValue::String(name.clone()));
					field.insert(TYPE.to_string(), to_json(ty));
					JsonValue::Object(field)
				})
				.collect();
			descriptor("Record", Some(JsonValue::Array(entries)))
		}
		ValueType::Digest {
			inner,
			accuracy,
		} => {
			let mut object = descriptor(
				"Digest",
				Some(value_type_json(&inner.map_or(ValueType::Any, ScalarType::value_type))),
			);
			if let JsonValue::Object(fields) = &mut object {
				fields.insert(ACCURACY.to_string(), JsonValue::from(*accuracy));
			}
			object
		}
		other => descriptor(&other.to_string(), None),
	}
}

pub fn from_caller_json(value: &JsonValue) -> Result<TypeSpec, String> {
	check_limits(value)?;
	from_json(value)
}

fn check_limits(value: &JsonValue) -> Result<(), String> {
	match value {
		JsonValue::Array(items) => items.iter().try_for_each(check_limits),
		JsonValue::Object(object) => {
			check_size(object)?;
			object.iter().try_for_each(|(key, item)| match item {
				JsonValue::String(name) if key == NAME || key == ENUM => {
					TypeNameLength::check(name, &Fragment::None).map_err(|error| error.to_string())
				}
				_ => check_limits(item),
			})
		}
		_ => Ok(()),
	}
}

fn check_size(object: &Map<String, JsonValue>) -> Result<(), String> {
	let Some(members) = object.get(UNDERLYING).and_then(JsonValue::as_array) else {
		return Ok(());
	};
	let size = match object.get(ID).and_then(JsonValue::as_str) {
		Some("Record") => TypeSize::of_fields(
			members.iter().filter_map(|field| field.get(NAME).and_then(JsonValue::as_str)),
		),
		Some("Tuple") => TypeSize::of_elements(members.len()),
		_ => return Ok(()),
	};
	size.check(&Fragment::None).map_err(|error| error.to_string())
}

pub fn from_json(value: &JsonValue) -> Result<TypeSpec, String> {
	let object = value.as_object().ok_or_else(|| format!("expected a type descriptor object, got {value}"))?;
	let id = object
		.get(ID)
		.and_then(JsonValue::as_str)
		.ok_or_else(|| format!("type descriptor is missing a string `{ID}`: {value}"))?;
	let underlying = object.get(UNDERLYING);

	if let Some(scalar) = scalar_from_id(id) {
		return Ok(TypeSpec::bare(scalar));
	}

	let child = || -> Result<TypeSpec, String> {
		let underlying = underlying.ok_or_else(|| format!("`{id}` needs an `{UNDERLYING}` type: {value}"))?;
		from_json(underlying)
	};

	let bare_child = || -> Result<ValueType, String> {
		let item = child()?;
		match item.optional {
			true => Err(format!("`{id}` cannot hold an optional type: {value}")),
			false => Ok(item.value_type),
		}
	};

	let scalar_child = || -> Result<ScalarType, String> {
		let ty = bare_child()?;
		ScalarType::try_from(&ty).map_err(|error| format!("`{id}` cannot hold it: {error}"))
	};

	let value_type = match id {
		"Enum" => object
			.get(ENUM)
			.and_then(JsonValue::as_str)
			.map(ValueType::enum_named)
			.ok_or_else(|| format!("`Enum` needs a string `{ENUM}`: {value}"))?,
		"Decimal" => {
			let precision = family_precision(
				object,
				ValueType::DECIMAL.precision().expect("decimal carries a precision"),
				value,
			)?;
			let scale_default = ValueType::DECIMAL.scale().expect("decimal carries a scale");
			let scale = family_param(object, SCALE, scale_default.value(), value)?;
			let scale = Scale::try_new_with_precision(scale, precision)
				.map_err(|error| format!("invalid `{SCALE}` {scale}: {error}"))?;
			ValueType::decimal(precision, scale)
		}
		"Option" => return Ok(TypeSpec::optional(bare_child()?)),
		"List" => ValueType::list(child()?),
		"DictionaryId" => ValueType::DictionaryId(scalar_child()?),
		"Tuple" => {
			let members = underlying
				.and_then(JsonValue::as_array)
				.ok_or_else(|| format!("`Tuple` needs an `{UNDERLYING}` array: {value}"))?;
			members.iter().map(from_json).collect::<Result<Vec<_>, _>>().map(ValueType::tuple)?
		}
		"Record" => {
			let fields = underlying
				.and_then(JsonValue::as_array)
				.ok_or_else(|| format!("`Record` needs an `{UNDERLYING}` array: {value}"))?;
			fields.iter()
				.map(|field| {
					let name = field
						.get(NAME)
						.and_then(JsonValue::as_str)
						.ok_or_else(|| format!("record field is missing `{NAME}`: {field}"))?;
					let ty = field
						.get(TYPE)
						.ok_or_else(|| format!("record field is missing `{TYPE}`: {field}"))?;
					Ok((name.to_string(), from_json(ty)?))
				})
				.collect::<Result<Vec<_>, String>>()
				.map(ValueType::record)?
		}
		"Digest" => {
			let inner = scalar_child()?;
			let accuracy = object
				.get(ACCURACY)
				.and_then(JsonValue::as_u64)
				.and_then(|accuracy| u32::try_from(accuracy).ok())
				.ok_or_else(|| format!("`Digest` needs an unsigned 32-bit `{ACCURACY}`: {value}"))?;
			Digest::new(inner, accuracy).map_err(|error| format!("invalid `Digest` type: {error}"))?;
			ValueType::digest(inner, accuracy)
		}
		unknown => return Err(format!("unknown type id `{unknown}`")),
	};
	Ok(TypeSpec::bare(value_type))
}

impl Serialize for WireColumnType {
	fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
		to_json(&self.type_spec).serialize(serializer).map_err(S::Error::custom)
	}
}

impl<'de> Deserialize<'de> for WireColumnType {
	fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
		let value = JsonValue::deserialize(deserializer)?;
		from_json(&value)
			.map(|type_spec| WireColumnType {
				type_spec,
			})
			.map_err(D::Error::custom)
	}
}

impl Serialize for WireValueType {
	fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
		to_json(&self.0).serialize(serializer).map_err(S::Error::custom)
	}
}

impl<'de> Deserialize<'de> for WireValueType {
	fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
		let value = JsonValue::deserialize(deserializer)?;
		from_json(&value).map(WireValueType).map_err(D::Error::custom)
	}
}
