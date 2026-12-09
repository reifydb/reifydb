// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::ValueError,
	fragment::{Fragment, LazyFragment},
	value::{
		decimal::{Decimal, parse::parse_decimal},
		is::{IsFloat, IsInt, IsUint},
		number::parse::{parse_float, parse_primitive_int, parse_primitive_uint},
		value_type::ValueType,
	},
};

use crate::value::cast::{convert::Convert, error::CastError, number::fit::fit_one};

fn invalid_number(mut e: ValueError, target: ValueType, lazy_fragment: &impl LazyFragment) -> ValueError {
	let base_fragment = lazy_fragment.fragment();
	e.0.with_fragment(base_fragment.clone());
	ValueError::from(CastError::InvalidNumber {
		fragment: base_fragment,
		target,
		cause: e.diagnostic(),
	})
}

pub(crate) fn int_of_text<T>(text: &str, target: ValueType, lazy_fragment: &impl LazyFragment) -> Result<T, ValueError>
where
	T: IsInt + 'static,
{
	parse_primitive_int::<T>(Fragment::internal(text)).map_err(|e| invalid_number(e, target, lazy_fragment))
}

pub(crate) fn uint_of_text<T>(
	text: &str,
	target: ValueType,
	lazy_fragment: &impl LazyFragment,
) -> Result<T, ValueError>
where
	T: IsUint + 'static,
{
	parse_primitive_uint::<T>(Fragment::internal(text)).map_err(|e| invalid_number(e, target, lazy_fragment))
}

pub(crate) fn float_of_text<T>(
	text: &str,
	target: ValueType,
	lazy_fragment: &impl LazyFragment,
) -> Result<T, ValueError>
where
	T: IsFloat + 'static,
{
	parse_float::<T>(Fragment::internal(text)).map_err(|e| invalid_number(e, target, lazy_fragment))
}

pub(crate) fn decimal_of_text(
	ctx: &impl Convert,
	text: &str,
	target: &ValueType,
	lazy_fragment: &impl LazyFragment,
) -> Result<Option<Decimal>, ValueError> {
	let parsed = parse_decimal(Fragment::internal(text))
		.map_err(|e| invalid_number(e, target.clone(), lazy_fragment))?;
	fit_one(ctx, parsed, target, lazy_fragment)
}
