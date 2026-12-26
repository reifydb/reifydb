// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	constraint::{precision::Precision, scale::Scale},
	decimal::arith::{ArithOp as CoreArithOp, arith_target as core_arith_target, family_digits, is_family},
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::function::support::coerce::promote_pair;

#[derive(Debug, Clone, Copy)]
pub enum BasicStrategy {
	Default,
	Saturate,
	Wrap,
	Zero,
	None,
}

#[derive(Debug, Clone, Copy)]
pub enum ArithShape {
	Two,
	Fallback,
	Strict,
}

pub(crate) fn arith_target(op: CoreArithOp, a: &ValueType, b: &ValueType, fallback: Option<&ValueType>) -> ValueType {
	let promoted = promote_pair(a.clone(), b.clone());
	if promoted == ValueType::Any {
		return ValueType::Any;
	}
	if *a == ValueType::Any || *b == ValueType::Any {
		return promoted;
	}
	let target = core_arith_target(op, a.clone(), b.clone());
	let Some(fallback) = fallback else {
		return target;
	};
	if !is_family(&target) {
		return target;
	}
	let digits = |ty: &ValueType| {
		if ty.is_floating_point() {
			family_digits(&ValueType::DECIMAL)
		} else {
			family_digits(ty)
		}
	};
	let (Some((target_digits, target_scale)), Some((fallback_digits, fallback_scale))) =
		(digits(&target), digits(fallback))
	else {
		return target;
	};
	let scale = target_scale.max(fallback_scale).min(Scale::MAX.value());
	let integer = target_digits.max(fallback_digits);
	ValueType::decimal(
		Precision::new(integer.saturating_add(scale).clamp(1, Precision::MAX.value())),
		Scale::new(scale),
	)
}

pub(crate) fn arith_return_type_of(args: &[TypeSpec], op: CoreArithOp, shape: ArithShape) -> TypeSpec {
	let (Some(a), Some(b)) = (args.first(), args.get(1)) else {
		return TypeSpec::bare(ValueType::Float64);
	};
	let fallback = match shape {
		ArithShape::Fallback => args.get(2),
		_ => None,
	};
	let target = arith_target(op, &a.value_type, &b.value_type, fallback.map(|fallback| &fallback.value_type));
	TypeSpec {
		optional: a.optional
			|| b.optional || fallback.is_some_and(|fallback| fallback.optional)
			|| target == ValueType::Any,
		value_type: target,
	}
}
