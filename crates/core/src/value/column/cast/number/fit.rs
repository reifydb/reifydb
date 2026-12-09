// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_value::{
	error::ValueError,
	fragment::LazyFragment,
	value::{
		number::safe::convert::SafeConvert,
		value_type::{ValueType, get::GetType},
	},
};

use crate::value::{
	cast::{
		convert::Convert,
		number::fit::{Fit, convert_fitted},
	},
	column::builder::ColumnBuilder,
};

pub(crate) fn convert_family<From, To>(
	values: &[From],
	name: &str,
	ctx: impl Convert,
	lazy_fragment: impl LazyFragment,
	target: ValueType,
	mut push: impl FnMut(&mut ColumnBuilder, To),
) -> Result<(FieldRef, ArrayRef), ValueError>
where
	From: Clone + SafeConvert<To> + GetType,
	To: GetType,
	Fit<To>: SafeConvert<To>,
{
	let mut out = ColumnBuilder::with_capacity(target.clone(), values.len());
	for value in values {
		match convert_fitted::<From, To>(&ctx, value.clone(), &target, &lazy_fragment)? {
			Some(value) => push(&mut out, value),
			None => out.push_none(),
		}
	}
	Ok(out.finish(name))
}
