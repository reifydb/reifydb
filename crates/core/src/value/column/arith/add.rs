// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef, LargeStringArray};
use arrow_schema::FieldRef;
use reifydb_value::{
	error::{BinaryOp, TypeError, ValueError},
	fragment::{Fragment, LazyFragment},
	reifydb_assertions,
	value::{
		column_view::{ColumnView, ViewData},
		container::{
			decimal_array::decimals, temporal_array::durations, varlen_array::get, wide_int_array::wides,
		},
		is::IsNumber,
		number::{promote::Promote, safe::add::SafeAdd},
		value_type::{ValueType, get::GetType},
	},
};

use crate::value::column::{
	arith::{
		ArithOp, arith_target, context::ArithContext, length_mismatch, option::arith_op_unwrap_option,
		output_len, row_of, scalar::FitFamily,
	},
	builder::ColumnBuilder,
	factory,
	push::Push,
};

pub fn add_columns(
	ctx: &ArithContext,
	left: &(FieldRef, ArrayRef),
	right: &(FieldRef, ArrayRef),
	fragment: impl LazyFragment + Copy,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	add_columns_inner(ctx, left, right, &|| fragment.fragment())
}

fn add_columns_inner(
	ctx: &ArithContext,
	left: &(FieldRef, ArrayRef),
	right: &(FieldRef, ArrayRef),
	fragment: &dyn Fn() -> Fragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	arith_op_unwrap_option(left, right, fragment.fragment(), |left, right| {
		let (left, right) = (ColumnView::try_from(left)?, ColumnView::try_from(right)?);
		let target = arith_target(ArithOp::Add, left.get_type(), right.get_type());

		dispatch_arith!(
			&left.data, &right.data;
			fixed: add_numeric, arb: add_numeric_clone (ctx, target, fragment);


			(ViewData::Duration(l), ViewData::Duration(r)) => {
				let (l, r) = (durations(l), durations(r));
				let values = (0..output_len(l.len(), r.len()))
					.map(|i| match (l.get(row_of(l.len(), i)), r.get(row_of(r.len(), i))) {
						(Some(lv), Some(rv)) => lv.try_add(*rv).map_err(|e| (*e).into()),
						_ => Err(length_mismatch(l.len(), r.len(), &fragment.fragment())),
					})
					.collect::<Result<Vec<_>, ValueError>>()?;
				Ok(factory::duration(fragment.fragment().text(), values))
			}


			(
				ViewData::Utf8 {
					container: l,
					..
				},
				ViewData::Utf8 {
					container: r,
					..
				},
			) => concat_strings(l, r, target, fragment.fragment()),


			(
				ViewData::Utf8 {
					container: l,
					..
				},
				r,
			) if can_promote_to_string(r) => concat_string_with_other(l, &right, true, target, fragment.fragment()),


			(
				l,
				ViewData::Utf8 {
					container: r,
					..
				},
			) if can_promote_to_string(l) => concat_string_with_other(r, &left, false, target, fragment.fragment()),

			_ => Err(TypeError::BinaryOperatorNotApplicable {
				operator: BinaryOp::Add,
				left: left.get_type(),
				right: right.get_type(),
				fragment: fragment.fragment(),
			}.into()),
		)
	})
}

fn add_numeric<L, R>(
	ctx: &ArithContext,
	l: &[L],
	r: &[R],
	target: ValueType,
	fragment: impl LazyFragment + Copy,
) -> Result<(FieldRef, ArrayRef), ValueError>
where
	L: GetType + Promote<R> + IsNumber,
	R: GetType + IsNumber,
	<L as Promote<R>>::Output: IsNumber,
	<L as Promote<R>>::Output: SafeAdd,
	ColumnBuilder: Push<<L as Promote<R>>::Output>,
{
	reifydb_assertions! {
		assert!(l.len() == r.len() || l.len() == 1 || r.len() == 1);
	}

	let mut data = ColumnBuilder::with_capacity(target, output_len(l.len(), r.len()));
	for i in 0..output_len(l.len(), r.len()) {
		if let Some(value) = ctx.add(&l[row_of(l.len(), i)], &r[row_of(r.len(), i)], fragment)? {
			data.push(value);
		} else {
			data.push_none()
		}
	}
	Ok(data.finish(fragment.fragment().text()))
}

fn add_numeric_clone<L, R>(
	ctx: &ArithContext,
	l: &[L],
	r: &[R],
	target: ValueType,
	fragment: impl LazyFragment + Copy,
) -> Result<(FieldRef, ArrayRef), ValueError>
where
	L: Clone + GetType + Promote<R> + IsNumber,
	R: Clone + GetType + IsNumber,
	<L as Promote<R>>::Output: IsNumber + FitFamily,
	<L as Promote<R>>::Output: SafeAdd,
	ColumnBuilder: Push<<L as Promote<R>>::Output>,
{
	reifydb_assertions! {
		assert!(l.len() == r.len() || l.len() == 1 || r.len() == 1);
	}

	let mut data = ColumnBuilder::with_capacity(target.clone(), output_len(l.len(), r.len()));
	for i in 0..output_len(l.len(), r.len()) {
		match (l.get(row_of(l.len(), i)), r.get(row_of(r.len(), i))) {
			(Some(l_val), Some(r_val)) => {
				let l_clone = l_val.clone();
				let r_clone = r_val.clone();
				match ctx.add(&l_clone, &r_clone, fragment)? {
					Some(value) => match ctx.fit_family(value, &target, fragment)? {
						Some(value) => data.push(value),
						None => data.push_none(),
					},
					None => data.push_none(),
				}
			}
			_ => data.push_none(),
		}
	}
	Ok(data.finish(fragment.fragment().text()))
}

fn can_promote_to_string(data: &ViewData) -> bool {
	matches!(
		data,
		ViewData::Bool(_)
			| ViewData::Float32(_)
			| ViewData::Float64(_)
			| ViewData::Int1(_) | ViewData::Int16(_)
			| ViewData::Int32(_) | ViewData::Int64(_)
			| ViewData::Int128(_) | ViewData::Uint1(_)
			| ViewData::Uint16(_) | ViewData::Uint32(_)
			| ViewData::Uint64(_) | ViewData::Uint128(_)
			| ViewData::Date(_) | ViewData::DateTime(_)
			| ViewData::Time(_) | ViewData::Duration(_)
			| ViewData::Uuid4(_) | ViewData::Uuid7(_)
			| ViewData::Blob { .. }
			| ViewData::Decimal { .. }
	)
}

fn concat_strings(
	l: &LargeStringArray,
	r: &LargeStringArray,
	target: ValueType,
	fragment: Fragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	reifydb_assertions! {
		assert!(l.len() == r.len() || l.len() == 1 || r.len() == 1);
	}

	let mut data = ColumnBuilder::with_capacity(target, output_len(l.len(), r.len()));
	for i in 0..output_len(l.len(), r.len()) {
		match (get(l, row_of(l.len(), i)), get(r, row_of(r.len(), i))) {
			(Some(l_str), Some(r_str)) => {
				let concatenated = format!("{}{}", l_str, r_str);
				data.push(concatenated);
			}
			_ => data.push_none(),
		}
	}
	Ok(data.finish(fragment.text()))
}

fn concat_string_with_other(
	string_data: &LargeStringArray,
	other_data: &ColumnView,
	string_is_left: bool,
	target: ValueType,
	fragment: Fragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	reifydb_assertions! {
		assert!(
			string_data.len() == other_data.len() || string_data.len() == 1 || other_data.len() == 1
		);
	}

	let len = output_len(string_data.len(), other_data.len());
	let mut data = ColumnBuilder::with_capacity(target, len);
	for i in 0..len {
		let other_row = row_of(other_data.len(), i);
		match (get(string_data, row_of(string_data.len(), i)), other_data.is_defined(other_row)) {
			(Some(str_val), true) => {
				let other_str = other_data.as_string(other_row);
				let concatenated = if string_is_left {
					format!("{}{}", str_val, other_str)
				} else {
					format!("{}{}", other_str, str_val)
				};
				data.push(concatenated);
			}
			_ => data.push_none(),
		}
	}
	Ok(data.finish(fragment.text()))
}
