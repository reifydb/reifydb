// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod any;
pub mod blob;
pub mod boolean;
pub mod convert;
pub mod error;
pub mod number;
pub mod temporal;
pub mod text;
pub mod uuid;

use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::{Fragment, LazyFragment},
	value::{Value, value_type::ValueType},
};

use self::{
	convert::{Convert, TargetConvert},
	uuid::value_to_uuid,
};

pub fn cast_value(value: Value, target: &ValueType) -> Result<Value, ValueError> {
	if value.get_type() == *target {
		return Ok(value);
	}
	let display = value.to_string();
	cast_scalar(
		TargetConvert {
			target: None,
		},
		value,
		target.clone(),
		&|| Fragment::internal(display.clone()),
	)
}

pub fn cast_scalar(
	ctx: impl Convert + Copy,
	value: Value,
	target: ValueType,
	lazy_fragment: &impl LazyFragment,
) -> Result<Value, ValueError> {
	if value.get_type() == target {
		return Ok(value);
	}
	if let Value::Any(inner) = &value
		&& matches!(target, ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_))
		&& inner.get_type() == target
	{
		return Ok(*inner.clone());
	}
	if let Value::None {
		..
	} = value
	{
		return Ok(Value::none_of(none_type(target)));
	}
	if let ValueType::Option(inner) = target {
		return cast_scalar(ctx, value, *inner, lazy_fragment);
	}
	if matches!(value, Value::Any(_) | Value::Type(_) | Value::List(_) | Value::Record(_) | Value::Tuple(_)) {
		if target == ValueType::Any {
			return Ok(Value::Any(Box::new(value)));
		}
		return any::any_value_to(ctx, &value, ValueType::Any, target, lazy_fragment);
	}
	let source = value.get_type();
	match &target {
		t if t.is_number() => number::value_to_number(&ctx, &value, target.clone(), lazy_fragment),
		t if t.is_blob() => blob::value_to_blob(&value, lazy_fragment),
		t if t.is_bool() => boolean::value_to_bool(&value, lazy_fragment),
		t if t.is_utf8() => text::value_to_text(&value, lazy_fragment),
		t if t.is_temporal() => temporal::value_to_temporal(&value, target.clone(), lazy_fragment),
		ValueType::IdentityId => value_to_uuid(&value, target.clone(), lazy_fragment),
		_ if source == ValueType::IdentityId => value_to_uuid(&value, target.clone(), lazy_fragment),
		t if t.is_uuid() || source.is_uuid() => value_to_uuid(&value, target.clone(), lazy_fragment),
		_ => Err(TypeError::UnsupportedCast {
			from: source,
			to: target.clone(),
			fragment: lazy_fragment.fragment(),
		}
		.into()),
	}
}

fn none_type(target: ValueType) -> ValueType {
	match target {
		ValueType::Option(inner) => none_type(*inner),
		ValueType::Tuple(_) => ValueType::Any,
		other => other,
	}
}
