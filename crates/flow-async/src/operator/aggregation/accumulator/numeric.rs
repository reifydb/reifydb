// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	Value,
	constraint::precision::Precision,
	number::safe::{add::SafeAdd, div::SafeDiv, sub::SafeSub},
	value_type::ValueType,
};

pub(crate) fn present(input: Option<&Value>) -> Option<&Value> {
	input.filter(|v| !matches!(v, Value::None { .. }))
}

pub(crate) fn sum_type(input: &ValueType) -> Option<ValueType> {
	Some(capacity(widen(&Value::zero_of(input)?).get_type()))
}

pub(crate) fn avg_type(input: &ValueType) -> Option<ValueType> {
	Some(capacity(widen(&Value::zero_of(input)?).checked_div(&Value::Int64(1))?.get_type()))
}

pub(crate) fn declared(value: Value) -> Value {
	let slot = capacity(value.get_type());
	value.adopt(&slot).unwrap_or_else(|err| panic!("aggregate value cannot take its declared type {slot:?}: {err}"))
}

fn capacity(value_type: ValueType) -> ValueType {
	match value_type {
		ValueType::Decimal {
			scale,
			..
		} => ValueType::Decimal {
			precision: Precision::MAX,
			scale,
		},
		other => other,
	}
}

pub(crate) fn widen(v: &Value) -> Value {
	v.checked_add(v).and_then(|two| two.checked_sub(v)).unwrap_or_else(|| v.clone())
}

pub(crate) fn is_negative(v: &Value) -> bool {
	match v {
		Value::Float64(f) => f.value() < 0.0,
		Value::Float32(f) => f.value() < 0.0,
		Value::Int8(i) => *i < 0,
		Value::Int16(i) => *i < 0,
		Value::Int32(i) => *i < 0,
		Value::Int64(i) => *i < 0,
		Value::Int128(i) => *i < 0,
		_ => false,
	}
}

fn neumaier(sum: f64, compensation: &mut f64, x: f64) -> f64 {
	let t = sum + x;
	if sum.abs() >= x.abs() {
		*compensation += (sum - t) + x;
	} else {
		*compensation += (x - t) + sum;
	}
	t
}

pub(crate) fn accumulate(accumulator: &Value, compensation: &mut f64, v: &Value, negate: bool) -> Value {
	if let (Value::Float64(sum), Value::Float64(x)) = (accumulator, v) {
		let x = if negate {
			-x.value()
		} else {
			x.value()
		};
		Value::float64(neumaier(sum.value(), compensation, x))
	} else if negate {
		accumulator.checked_sub(v).unwrap_or_else(Value::none)
	} else {
		accumulator.checked_add(v).unwrap_or_else(Value::none)
	}
}

pub(crate) fn accumulate_pair(
	accumulator: &Value,
	compensation: &mut f64,
	other: &Value,
	other_compensation: f64,
	negate: bool,
) -> Value {
	let folded = accumulate(accumulator, compensation, other, negate);
	if let Value::Float64(sum) = &folded {
		let x = if negate {
			-other_compensation
		} else {
			other_compensation
		};
		Value::float64(neumaier(sum.value(), compensation, x))
	} else {
		folded
	}
}

pub(crate) fn finalize_compensated(accumulator: &Value, compensation: f64, seen_negative: bool) -> Value {
	match accumulator {
		Value::Float64(f) => {
			let x = f.value() + compensation;
			if !seen_negative && x < 0.0 {
				Value::float64(0.0)
			} else {
				Value::float64(x)
			}
		}
		other => other.clone(),
	}
}
