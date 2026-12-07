// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef, BooleanArray};
use arrow_schema::FieldRef;
use reifydb_core::internal_error;
use reifydb_value::{
	error::{BinaryOp, Diagnostic, IntoDiagnostic, TypeError, ValueError},
	fragment::Fragment,
	value::{Value, value_type::ValueType},
};

use crate::expression::compare::{
	CompareOp, Equal, GreaterThan, GreaterThanEqual, LessThan, LessThanEqual, NotEqual, compare_columns,
};

pub(super) fn compare_error(operator: BinaryOp) -> impl FnOnce(Fragment, ValueType, ValueType) -> Diagnostic {
	move |fragment, left, right| {
		TypeError::BinaryOperatorNotApplicable {
			operator,
			left,
			right,
			fragment,
		}
		.into_diagnostic()
	}
}

pub(super) fn compare_kernel(
	op: &BinaryOp,
	left: &(FieldRef, ArrayRef),
	right: &(FieldRef, ArrayRef),
	fragment: &Fragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let fragment = fragment.clone();
	match op {
		BinaryOp::Equal => compare_columns::<Equal>(left, right, fragment, compare_error(BinaryOp::Equal)),
		BinaryOp::NotEqual => {
			compare_columns::<NotEqual>(left, right, fragment, compare_error(BinaryOp::NotEqual))
		}
		BinaryOp::LessThan => {
			compare_columns::<LessThan>(left, right, fragment, compare_error(BinaryOp::LessThan))
		}
		BinaryOp::LessThanEqual => {
			compare_columns::<LessThanEqual>(left, right, fragment, compare_error(BinaryOp::LessThanEqual))
		}
		BinaryOp::GreaterThan => {
			compare_columns::<GreaterThan>(left, right, fragment, compare_error(BinaryOp::GreaterThan))
		}
		BinaryOp::GreaterThanEqual => compare_columns::<GreaterThanEqual>(
			left,
			right,
			fragment,
			compare_error(BinaryOp::GreaterThanEqual),
		),
		other => Err(internal_error!("{:?} is not a comparison", other)),
	}
}

pub(super) fn compare_values(op: &BinaryOp, left: &Value, right: &Value) -> Result<bool, ValueError> {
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

pub(super) fn compare_texts(op: &BinaryOp, left: &str, right: &str) -> Result<bool, ValueError> {
	match op {
		BinaryOp::Equal => Ok(left == right),
		BinaryOp::NotEqual => Ok(left != right),
		other => Err(internal_error!("{:?} does not apply to enums", other)),
	}
}

pub(super) fn first_bool(array: &BooleanArray) -> Option<bool> {
	match array.is_null(0) {
		true => None,
		false => Some(array.value(0)),
	}
}

pub(super) fn member_of(value: &ArrayRef, items: &[ArrayRef]) -> Result<Option<bool>, ValueError> {
	let mut found = Some(false);
	for item in items {
		match first_bool(&Equal::kernel(value, item)?) {
			Some(true) => return Ok(Some(true)),
			Some(false) => {}
			None => found = None,
		}
	}
	Ok(found)
}
