// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::internal_error;
use reifydb_value::{
	error::{BinaryOp, ValueError},
	value::{Value, value_type::ValueType},
};

use crate::expression::compare::compare_widened;

pub(crate) fn bound(
	op: &BinaryOp,
	value: &Value,
	bound: Value,
	target: &Option<ValueType>,
) -> Result<Option<bool>, ValueError> {
	let Some(target) = target else {
		return Ok(None);
	};
	match (value, &bound) {
		(
			Value::None {
				..
			},
			_,
		)
		| (
			_,
			Value::None {
				..
			},
		) => Ok(None),
		_ => compare_widened(op, value.clone(), bound, target).map(Some),
	}
}

pub(crate) fn compare_values(op: &BinaryOp, left: &Value, right: &Value) -> Result<bool, ValueError> {
	Ok(match op {
		BinaryOp::Equal => left == right,
		BinaryOp::NotEqual => left != right,
		BinaryOp::LessThan => left < right,
		BinaryOp::LessThanEqual => left <= right,
		BinaryOp::GreaterThan => left > right,
		BinaryOp::GreaterThanEqual => left >= right,
		other => return Err(internal_error!("{:?} is not a comparison", other)),
	})
}

pub(crate) fn compare_texts(op: &BinaryOp, left: &str, right: &str) -> Result<bool, ValueError> {
	match op {
		BinaryOp::Equal => Ok(left == right),
		BinaryOp::NotEqual => Ok(left != right),
		other => Err(internal_error!("{:?} does not apply to enums", other)),
	}
}
