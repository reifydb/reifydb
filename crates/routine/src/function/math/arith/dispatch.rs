// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::value::column::arith::{
	ArithOp as CoreArithOp, arith_target as core_arith_target, family_digits, is_family,
};
use reifydb_value::value::{
	constraint::{precision::Precision, scale::Scale},
	value_type::ValueType,
};

use crate::function::support::coerce::{kernel_type, promote_pair};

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

fn unwrap_option(ty: ValueType) -> ValueType {
	match ty {
		ValueType::Option(inner) => *inner,
		other => other,
	}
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
	let Some(fallback) = fallback.map(|fallback| unwrap_option(fallback.clone())) else {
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
		(digits(&target), digits(&fallback))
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

pub(crate) fn arith_return_type_of(args: &[(ValueType, bool)], op: CoreArithOp, shape: ArithShape) -> ValueType {
	let (Some((a, a_nullable)), Some((b, b_nullable))) = (args.first(), args.get(1)) else {
		return ValueType::Float64;
	};
	let fallback = match shape {
		ArithShape::Fallback => args.get(2),
		_ => None,
	};
	let fallback_type = fallback.map(|(value_type, _)| kernel_type(value_type));
	let target = arith_target(op, &kernel_type(a), &kernel_type(b), fallback_type.as_ref());
	if *a_nullable || *b_nullable || target == ValueType::Any {
		ValueType::Option(Box::new(target))
	} else {
		target
	}
}
