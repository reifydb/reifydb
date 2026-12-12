// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod base;

use reifydb_value::{
	fragment::Fragment,
	util::hex::decode,
	value::{
		Value,
		blob::Blob,
		constraint::{precision::Precision, scale::Scale},
		date::Date,
		datetime::DateTime,
		decimal::{Decimal, parse::parse_decimal},
		diff_type::DiffType,
		digest::Digest,
		duration::Duration,
		enum_variant::EnumVariant,
		identity::IdentityId,
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		temporal::parse::{
			date::parse_date, datetime::parse_datetime, duration::parse_duration, time::parse_time,
		},
		time::Time,
		uuid::{
			Uuid4, Uuid7,
			parse::{parse_uuid4, parse_uuid7},
		},
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};
use serde::de::Error as _;
use serde_json::{Error, Value as JsonValue, from_str, from_value};

use crate::{
	error::DecodeError,
	frame::{
		Frame,
		decode::{Cells, decoded_column, frame_rows},
	},
	json::{NONE_MARKER, excerpt, from::base::base_column, types::ResponseFrame},
	unscaled::decimal_unscaled,
};

pub fn frames_from_json(json: &str) -> Result<Vec<Frame>, Error> {
	let response_frames: Vec<ResponseFrame> = from_str(json)?;
	frames_from_response(response_frames)
}

pub fn frames_from_envelope(body: JsonValue) -> Result<Vec<Frame>, Error> {
	let mut envelope = match body {
		JsonValue::Object(envelope) => envelope,
		other => {
			return Err(Error::custom(format!(
				"frames envelope is not an object: {}",
				excerpt(&other.to_string())
			)));
		}
	};
	let frames = envelope.remove("frames").ok_or_else(|| Error::custom("frames envelope has no `frames` key"))?;
	frames_from_response(from_value(frames)?)
}

fn frames_from_response(response_frames: Vec<ResponseFrame>) -> Result<Vec<Frame>, Error> {
	response_frames.into_iter().map(response_frame_to_frame).collect::<Result<_, _>>().map_err(Error::custom)
}

fn response_frame_to_frame(frame: ResponseFrame) -> Result<Frame, DecodeError> {
	for (key, present) in [
		("row_numbers", !frame.row_numbers.is_empty()),
		("created_at", !frame.created_at.is_empty()),
		("updated_at", !frame.updated_at.is_empty()),
		("time", !frame.time.is_empty()),
	] {
		if present {
			return Err(DecodeError::InvalidData(format!(
				"frame key {key} is not supported, system columns travel as # columns"
			)));
		}
	}

	let columns = frame
		.columns
		.into_iter()
		.map(|col| convert_column_to_data(&col.name, col.r#type.type_spec, col.payload))
		.collect::<Result<Vec<_>, DecodeError>>()?;
	let row_count = columns.first().map_or(0, |(_, _, values)| values.len());

	let op =
		frame.op.map(|raw| {
			DiffType::from_u8(raw)
				.ok_or_else(|| DecodeError::InvalidData(format!("unknown frame op {raw}")))
		})
		.transpose()?;

	let mut frame = frame_rows(columns, row_count)?;
	frame.op = op;
	Ok(frame)
}

fn cell_error(column: &str, row: usize, ty: &ValueType, text: &str) -> DecodeError {
	column_error(column, row, format!("cannot parse '{}' as {ty}", excerpt(text)))
}

fn column_error(column: &str, row: usize, reason: String) -> DecodeError {
	DecodeError::ColumnDecodeFailed {
		column_name: column.to_string(),
		row_index: Some(row),
		source: Box::new(DecodeError::InvalidData(reason)),
	}
}

pub fn parse_value(ty: &TypeSpec, text: &str) -> Result<Value, DecodeError> {
	if text == NONE_MARKER {
		return none_for(ty);
	}
	parse_base(&ty.value_type, text)
		.ok_or_else(|| DecodeError::InvalidData(format!("cannot parse '{text}' as {ty}")))
}

fn none_for(ty: &TypeSpec) -> Result<Value, DecodeError> {
	match ty.optional {
		true => Ok(Value::None {
			inner: ty.value_type.clone(),
		}),
		false => Err(DecodeError::InvalidData(format!("none marker for non-Option type {ty}"))),
	}
}

pub fn parse_json_value(ty: &TypeSpec, json: &JsonValue) -> Result<Value, DecodeError> {
	if json.as_str() == Some(NONE_MARKER) {
		return none_for(ty);
	}
	match &ty.value_type {
		ValueType::List(element) => {
			let inner = element.spec();
			let items = json
				.as_array()
				.ok_or_else(|| DecodeError::InvalidData(format!("cannot parse '{json}' as {ty}")))?;
			let values = items
				.iter()
				.map(|item| parse_json_value(&inner, item))
				.collect::<Result<Vec<_>, _>>()?;
			Ok(Value::List(values, *element))
		}
		ValueType::Record(types) => {
			let obj = json
				.as_object()
				.ok_or_else(|| DecodeError::InvalidData(format!("cannot parse '{json}' as {ty}")))?;
			let values = types
				.fields()
				.iter()
				.map(|(name, field_ty)| {
					let item = obj.get(name).ok_or_else(|| {
						DecodeError::InvalidData(format!(
							"record is missing field '{name}' for {ty}"
						))
					})?;
					Ok((name.clone(), parse_json_value(field_ty, item)?))
				})
				.collect::<Result<Vec<_>, DecodeError>>()?;
			Ok(Value::Record(values, *types))
		}
		_ => {
			let text = json.as_str().ok_or_else(|| {
				DecodeError::InvalidData(format!("expected a JSON string for {ty}, got {json}"))
			})?;
			parse_value(ty, text)
		}
	}
}

fn parse_base(base: &ValueType, text: &str) -> Option<Value> {
	match base {
		ValueType::Bool => text.parse().ok().map(Value::Bool),
		ValueType::Float32 => parse_float32(text).map(Value::Float32),
		ValueType::Float64 => parse_float64(text).map(Value::Float64),
		ValueType::Int8 => text.parse().ok().map(Value::Int8),
		ValueType::Int16 => text.parse().ok().map(Value::Int16),
		ValueType::Int32 => text.parse().ok().map(Value::Int32),
		ValueType::Int64 => text.parse().ok().map(Value::Int64),
		ValueType::Int128 => text.parse().ok().map(Value::Int128),
		ValueType::Utf8 => Some(Value::Utf8(text.to_string())),
		ValueType::Enum(name) => Some(Value::Enum(EnumVariant::new(name.name(), text), *name)),
		ValueType::Uint8 => text.parse().ok().map(Value::Uint8),
		ValueType::Uint16 => text.parse().ok().map(Value::Uint16),
		ValueType::Uint32 => text.parse().ok().map(Value::Uint32),
		ValueType::Uint64 => text.parse().ok().map(Value::Uint64),
		ValueType::Uint128 => text.parse().ok().map(Value::Uint128),
		ValueType::Date => parse_date_text(text).map(Value::Date),
		ValueType::DateTime => parse_datetime_text(text).map(Value::DateTime),
		ValueType::Time => parse_time_text(text).map(Value::Time),
		ValueType::Duration => parse_duration_text(text).map(Value::Duration),
		ValueType::Uuid4 => parse_uuid4_text(text).map(Value::Uuid4),
		ValueType::Uuid7 => parse_uuid7_text(text).map(Value::Uuid7),
		ValueType::IdentityId => parse_identity_id(text).map(Value::IdentityId),
		ValueType::Blob => parse_blob(text).map(Value::Blob),
		ValueType::Decimal {
			precision,
			scale,
		} => parse_decimal_text(text, *precision, *scale).map(Value::Decimal),
		ValueType::Digest {
			inner,
			accuracy,
		} => parse_digest_text(&inner.spec().value_type, *accuracy, text)
			.map(|digest| Value::Digest(Box::new(digest))),
		ValueType::Any
		| ValueType::DictionaryId(_)
		| ValueType::List(_)
		| ValueType::Record(_)
		| ValueType::Tuple(_) => Some(Value::Utf8(text.to_string())),
	}
}

fn parse_float32(text: &str) -> Option<OrderedF32> {
	OrderedF32::try_from(text.parse::<f32>().ok()?).ok()
}

fn parse_float64(text: &str) -> Option<OrderedF64> {
	OrderedF64::try_from(text.parse::<f64>().ok()?).ok()
}

fn parse_date_text(text: &str) -> Option<Date> {
	parse_date(Fragment::internal(text)).ok()
}

fn parse_datetime_text(text: &str) -> Option<DateTime> {
	parse_datetime(Fragment::internal(text))
		.ok()
		.or_else(|| DateTime::from_epoch_secs(text.parse::<i64>().ok()?).ok())
}

fn parse_time_text(text: &str) -> Option<Time> {
	parse_time(Fragment::internal(text)).ok()
}

fn parse_duration_text(text: &str) -> Option<Duration> {
	parse_duration(Fragment::internal(text)).ok()
}

fn parse_uuid4_text(text: &str) -> Option<Uuid4> {
	parse_uuid4(Fragment::internal(text)).ok()
}

fn parse_uuid7_text(text: &str) -> Option<Uuid7> {
	parse_uuid7(Fragment::internal(text)).ok()
}

fn parse_identity_id(text: &str) -> Option<IdentityId> {
	parse_uuid7_text(text).map(IdentityId::from)
}

fn parse_blob(text: &str) -> Option<Blob> {
	Blob::from_hex(Fragment::internal(text)).ok()
}

fn parse_digest_text(inner: &ValueType, accuracy: u32, text: &str) -> Option<Digest> {
	let bytes = decode(text.strip_prefix("0x")?).ok()?;
	let digest = Digest::decode(&bytes).ok()?;
	(*digest.inner() == *inner && digest.accuracy() == accuracy).then_some(digest)
}

fn parse_decimal_text(text: &str, precision: Precision, scale: Scale) -> Option<Decimal> {
	let value = parse_decimal(Fragment::internal(text)).ok()?;
	let unscaled = decimal_unscaled(&value, precision, scale)?;
	Decimal::from_parts(unscaled, scale.value(), precision)
}

pub fn convert_column_to_data(
	name: &str,
	target: TypeSpec,
	data: Vec<JsonValue>,
) -> Result<(String, FieldType, Vec<Value>), DecodeError> {
	let base = &target.value_type;
	if matches!(base, ValueType::List(_) | ValueType::Record(_)) {
		return convert_list_or_record_column(name, &target, data);
	}
	let data: Vec<String> = data
		.into_iter()
		.enumerate()
		.map(|(row, payload)| match payload {
			JsonValue::String(text) => Ok(text),
			other => Err(column_error(
				name,
				row,
				format!("expected a JSON string for {target}, got {other}"),
			)),
		})
		.collect::<Result<_, _>>()?;
	let mut mask = vec![true; data.len()];
	let mut rows = Vec::with_capacity(data.len());
	for (row, payload) in data.into_iter().enumerate() {
		match payload == NONE_MARKER {
			false => rows.push(Some(payload)),
			true if target.optional => {
				mask[row] = false;
				rows.push(None);
			}
			true => {
				return Err(column_error(
					name,
					row,
					format!("none marker for non-Option type {target}"),
				));
			}
		}
	}
	let (value_type, cells) = base_column(name, base, rows)?;
	column(name, value_type, cells, target.optional.then_some(mask))
}

fn column(
	name: &str,
	value_type: ValueType,
	cells: Cells,
	mask: Option<Vec<bool>>,
) -> Result<(String, FieldType, Vec<Value>), DecodeError> {
	decoded_column(name, value_type, cells, mask, None).map_err(|error| DecodeError::ColumnDecodeFailed {
		column_name: name.to_string(),
		row_index: None,
		source: Box::new(error),
	})
}

fn convert_list_or_record_column(
	name: &str,
	target: &TypeSpec,
	data: Vec<JsonValue>,
) -> Result<(String, FieldType, Vec<Value>), DecodeError> {
	let base = TypeSpec::bare(target.value_type.clone());
	let mut mask = vec![true; data.len()];
	let mut values = Vec::with_capacity(data.len());
	for (row, payload) in data.into_iter().enumerate() {
		match payload.as_str() == Some(NONE_MARKER) {
			false => {
				let value = parse_json_value(&base, &payload)
					.map_err(|e| column_error(name, row, e.to_string()))?;
				if let Value::None {
					..
				} = value
				{
					return Err(column_error(
						name,
						row,
						format!("none for non-Option type {target}"),
					));
				}
				values.push(Some(value));
			}
			true if target.optional => {
				mask[row] = false;
				values.push(None);
			}
			true => {
				return Err(column_error(
					name,
					row,
					format!("none marker for non-Option type {target}"),
				));
			}
		}
	}
	column(name, target.value_type.clone(), values, target.optional.then_some(mask))
}
