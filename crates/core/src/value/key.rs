// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	key::serializer::KeySerializer,
	tag::{TypeTag, ValueKind},
};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		value_type::ValueType,
	},
};

pub fn extend_key(row: &mut KeySerializer, value: &Value, key_type: &ValueType) -> Result<(), ValueError> {
	match value {
		Value::None {
			..
		} => {
			row.try_extend_value(&Value::None {
				inner: key_type.clone(),
			})?;
		}
		Value::Decimal(decimal) => {
			let normal = decimal.normalize();
			row.extend_kind(ValueKind::Decimal).extend_decimal(
				&normal,
				Precision::MAX,
				Scale::new(normal.scale()),
			)?;
		}
		Value::Enum(variant) => {
			row.extend_kind(ValueKind::Enum).extend_str(&variant.variant);
		}
		present => {
			row.try_extend_value(present)?;
		}
	}
	Ok(())
}

pub fn stored_key_base_type(value_type: &ValueType) -> ValueType {
	match value_type {
		ValueType::Option(inner) => stored_key_base_type(inner),
		ValueType::Tuple(_) => ValueType::Any,
		other => other.clone(),
	}
}

pub fn extend_stored_key(row: &mut KeySerializer, value: &Value, base_type: &ValueType) -> Result<(), ValueError> {
	match (base_type, value) {
		(
			_,
			Value::None {
				..
			},
		) => extend_stored_none(row, base_type)?,
		(ValueType::Float32, Value::Float32(value)) if value.value().is_nan() => {
			extend_stored_none(row, base_type)?
		}
		(ValueType::Float64, Value::Float64(value)) if value.value().is_nan() => {
			extend_stored_none(row, base_type)?
		}
		(ValueType::Float32, Value::Float32(value)) => {
			let value = value.value();
			row.extend_kind(ValueKind::Float32).extend_f32(if value == 0.0 {
				0.0
			} else {
				value
			});
		}
		(ValueType::Float64, Value::Float64(value)) => {
			let value = value.value();
			row.extend_kind(ValueKind::Float64).extend_f64(if value == 0.0 {
				0.0
			} else {
				value
			});
		}
		(ValueType::Utf8, Value::Utf8(text)) => {
			row.extend_kind(ValueKind::Utf8).extend_str(text);
		}
		(ValueType::Blob, Value::Blob(blob)) => {
			row.extend_kind(ValueKind::Blob).extend_bytes(blob.as_bytes());
		}
		(ValueType::Any, present) if !matches!(present, Value::Any(_)) => {
			row.try_extend_value(&Value::Any(Box::new(present.clone())))?;
		}
		(_, present) => {
			row.try_extend_value(present)?;
		}
	}
	Ok(())
}

fn extend_stored_none(row: &mut KeySerializer, base_type: &ValueType) -> Result<(), ValueError> {
	match base_type {
		ValueType::Float32 | ValueType::Float64 => {
			row.extend_raw(&[
				ValueKind::None.byte(),
				TypeTag::of_type(base_type)
					.expect("option nesting in a key none inner exceeds the supported depth")
					.byte(),
			]);
		}
		_ => {
			row.try_extend_value(&Value::None {
				inner: base_type.clone(),
			})?;
		}
	}
	Ok(())
}
