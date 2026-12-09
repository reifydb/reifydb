// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef};
use arrow_buffer::NullBuffer;
use arrow_schema::FieldRef;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	util::bitmap::and_nulls,
	value::{column_view::ColumnView, value_type::ValueType},
};

use crate::value::column::{
	arith::output_len,
	builder::ColumnBuilder,
	factory::none_typed,
	nulls::{split_nulls, with_nulls},
};

pub fn is_all_none(nulls: Option<&NullBuffer>) -> bool {
	nulls.is_some_and(|nulls| nulls.null_count() == nulls.len())
}

pub fn combine_option_bitvecs(a: Option<&NullBuffer>, b: Option<&NullBuffer>) -> Option<NullBuffer> {
	match (a, b) {
		(Some(a), Some(b)) => Some(and_nulls(a, b)),
		(Some(a), None) => Some(a.clone()),
		(None, Some(b)) => Some(b.clone()),
		(None, None) => None,
	}
}

fn empty_like(column: &(FieldRef, ArrayRef)) -> Result<(FieldRef, ArrayRef), ValueError> {
	Ok(ColumnBuilder::like(&ColumnView::try_from(column)?, 0).finish(column.0.name()))
}

pub fn binary_op_unwrap_option(
	left: &(FieldRef, ArrayRef),
	right: &(FieldRef, ArrayRef),
	fragment: Fragment,
	inner: impl FnOnce(&(FieldRef, ArrayRef), &(FieldRef, ArrayRef)) -> Result<(FieldRef, ArrayRef), ValueError>,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let (left_data, left_nulls) = split_nulls(left.clone())?;
	let (right_data, right_nulls) = split_nulls(right.clone())?;

	if is_all_none(left_nulls.as_ref()) || is_all_none(right_nulls.as_ref()) {
		let ty = if ColumnView::try_from(left)?.is_untyped_none()
			|| ColumnView::try_from(right)?.is_untyped_none()
		{
			ValueType::Bool
		} else {
			ColumnView::try_from(&inner(&empty_like(&left_data)?, &empty_like(&right_data)?)?)?.get_type()
		};
		return Ok(none_typed(fragment.text(), ty, output_len(left_data.1.len(), right_data.1.len())));
	}

	let combined_nulls = combine_option_bitvecs(left_nulls.as_ref(), right_nulls.as_ref());

	let result = inner(&left_data, &right_data)?;

	match combined_nulls {
		Some(nulls) => with_nulls(result, nulls),
		None => Ok(result),
	}
}
