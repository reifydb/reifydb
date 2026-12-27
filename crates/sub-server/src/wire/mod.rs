// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::json::{from::parse_json_value, wire_type, wire_type::WireValueType};
use reifydb_value::{
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		decimal::parse::parse_decimal,
		duration::Duration,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as DeError};
use serde_json::Value as JsonValue;

#[derive(Debug)]
pub struct WireValue {
	pub r#type: WireValueType,
	pub value: JsonValue,
}

pub fn resolve_type(r#type: &JsonValue, value: &JsonValue) -> Result<TypeSpec, String> {
	let is_bare_decimal = r#type.as_object().is_some_and(|object| {
		object.get("id").and_then(JsonValue::as_str) == Some("Decimal") && !object.contains_key("scale")
	});

	if is_bare_decimal
		&& let Some(text) = value.as_str()
		&& let Ok(decimal) = parse_decimal(Fragment::internal(text))
	{
		let precision = r#type
			.as_object()
			.and_then(|object| object.get("precision"))
			.and_then(JsonValue::as_u64)
			.and_then(|precision| u8::try_from(precision).ok())
			.and_then(|precision| Precision::try_new(precision).ok())
			.unwrap_or(Precision::MAX);
		let scale =
			Scale::try_new_with_precision(decimal.scale(), precision).map_err(|error| error.to_string())?;
		return Ok(TypeSpec::bare(ValueType::decimal(precision, scale)));
	}

	wire_type::from_caller_json(r#type)
}

impl<'de> Deserialize<'de> for WireValue {
	fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
		#[derive(Deserialize)]
		struct Raw {
			#[serde(rename = "type")]
			r#type: JsonValue,
			value: JsonValue,
		}
		let raw = Raw::deserialize(deserializer)?;
		WireValue::parse(&raw.r#type, raw.value).map_err(D::Error::custom)
	}
}

impl Serialize for WireValue {
	fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
		#[derive(Serialize)]
		struct Raw<'a> {
			#[serde(rename = "type")]
			r#type: JsonValue,
			value: &'a JsonValue,
		}
		Raw {
			r#type: wire_type::to_json(&self.r#type.0),
			value: &self.value,
		}
		.serialize(serializer)
	}
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum WireParams {
	Ordinal(Vec<WireValue>),
	Named(HashMap<String, WireValue>),
}

impl<'de> Deserialize<'de> for WireParams {
	fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
		match JsonValue::deserialize(deserializer)? {
			JsonValue::Array(items) => items
				.into_iter()
				.enumerate()
				.map(|(index, item)| wire_value(&format!("${}", index + 1), item))
				.collect::<Result<_, _>>()
				.map(WireParams::Ordinal)
				.map_err(D::Error::custom),
			JsonValue::Object(entries) => entries
				.into_iter()
				.map(|(key, item)| wire_value(&format!("${key}"), item).map(|wire| (key, wire)))
				.collect::<Result<_, _>>()
				.map(WireParams::Named)
				.map_err(D::Error::custom),
			other => Err(D::Error::custom(format!("params must be a list or a map, got {other}"))),
		}
	}
}

fn wire_value(parameter: &str, item: JsonValue) -> Result<WireValue, String> {
	WireValue::deserialize(item).map_err(|e| format!("parameter {parameter}: {e}"))
}

fn wire_value_to_value(parameter: &str, wire: WireValue) -> Result<Value, String> {
	parse_json_value(&wire.r#type.0, &wire.value).map_err(|e| format!("parameter {parameter}: {e}"))
}

impl WireValue {
	pub fn parse(r#type: &JsonValue, value: JsonValue) -> Result<Self, String> {
		let ty = resolve_type(r#type, &value)?;
		Ok(WireValue {
			r#type: WireValueType::from(ty),
			value,
		})
	}

	pub fn into_duration(self, option: &str) -> Result<Duration, String> {
		match parse_json_value(&self.r#type.0, &self.value).map_err(|e| format!("option {option}: {e}"))? {
			Value::Duration(duration) => Ok(duration),
			other => Err(format!("option {option}: expected Duration, got {}", other.get_type())),
		}
	}
}

impl WireParams {
	pub fn into_params(self) -> Result<Params, String> {
		match self {
			WireParams::Ordinal(items) => {
				let mut values = Vec::with_capacity(items.len());
				for (index, item) in items.into_iter().enumerate() {
					values.push(wire_value_to_value(&format!("${}", index + 1), item)?);
				}
				Ok(Params::Ordinal(Arc::new(values)))
			}
			WireParams::Named(map) => {
				let mut result = HashMap::with_capacity(map.len());
				for (key, wire) in map {
					let value = wire_value_to_value(&format!("${key}"), wire)?;
					result.insert(key, value);
				}
				Ok(Params::Named(Arc::new(result)))
			}
		}
	}
}

#[cfg(test)]
mod tests;
