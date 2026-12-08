// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, mem::discriminant};

use reifydb_core::{
	expression::compound::PrefixOperator,
	internal_error,
	value::column::arith::{ArithOp, arith_target, context::ArithContext},
};
use reifydb_value::{
	error::{BinaryOp, TypeError, ValueError},
	fragment::Fragment,
	value::{
		Value,
		decimal::Decimal,
		is::IsNumber,
		number::{
			promote::Promote,
			safe::{
				add::SafeAdd, convert::SafeConvert, div::SafeDiv, mul::SafeMul,
				remainder::SafeRemainder, sub::SafeSub,
			},
		},
		to_value::ToValue,
		value_type::ValueType,
	},
};

use crate::tree::cell::Shape;

type Run = fn(
	&ArithContext,
	ArithOp,
	(&Value, &ValueType),
	(&Value, &ValueType),
	&ValueType,
	&Fragment,
) -> Result<Option<Value>, ValueError>;

pub(crate) struct Scalar {
	run: Run,
	pub(crate) left: ValueType,
	pub(crate) right: ValueType,
	pub(crate) target: ValueType,
}

pub(crate) enum Arith {
	Kernel,
	Untyped,
	Scalar(Scalar),
}

trait Operand: Sized {
	fn of(value: &Value, declared: &ValueType) -> Option<Self>;
}

macro_rules! impl_operand {
	($($variant:ident => $native:ty),* $(,)?) => {
		$(
			impl Operand for $native {
				fn of(value: &Value, _declared: &ValueType) -> Option<Self> {
					match value {
						Value::$variant(value) => Some(*value),
						_ => None,
					}
				}
			}
		)*
	};
}

impl_operand!(
	Int8 => i8,
	Int16 => i16,
	Int32 => i32,
	Int64 => i64,
	Int128 => i128,
	Uint8 => u8,
	Uint16 => u16,
	Uint32 => u32,
	Uint64 => u64,
	Uint128 => u128,
);

impl Operand for f32 {
	fn of(value: &Value, _declared: &ValueType) -> Option<Self> {
		match value {
			Value::Float32(value) => Some(value.value()),
			_ => None,
		}
	}
}

impl Operand for f64 {
	fn of(value: &Value, _declared: &ValueType) -> Option<Self> {
		match value {
			Value::Float64(value) => Some(value.value()),
			_ => None,
		}
	}
}

impl Operand for Decimal {
	fn of(value: &Value, declared: &ValueType) -> Option<Self> {
		match (value, declared) {
			(
				Value::Decimal(value),
				ValueType::Decimal {
					precision,
					scale,
				},
			) => value.fits(precision.value(), scale.value()),
			_ => None,
		}
	}
}

trait Answer: Sized {
	fn answer(
		self,
		arith: &ArithContext,
		target: &ValueType,
		fragment: &Fragment,
	) -> Result<Option<Value>, ValueError>;
}

macro_rules! impl_wide_answer {
	($wide:ty, $own:ident, [$($variant:ident => $native:ty),* $(,)?]) => {
		impl Answer for $wide {
			fn answer(
				self,
				_arith: &ArithContext,
				target: &ValueType,
				_fragment: &Fragment,
			) -> Result<Option<Value>, ValueError> {
				Ok(match target {
					ValueType::$own => Some(Value::$own(self)),
					$(
						ValueType::$variant => {
							Some(Value::$variant(<$wide as SafeConvert<$native>>::saturating_convert(self)))
						}
					)*
					_ => None,
				})
			}
		}
	};
}

impl_wide_answer!(i128, Int128, [
	Int8 => i8,
	Int16 => i16,
	Int32 => i32,
	Int64 => i64,
	Uint8 => u8,
	Uint16 => u16,
	Uint32 => u32,
	Uint64 => u64,
	Uint128 => u128,
]);

impl_wide_answer!(u128, Uint128, [
	Int8 => i8,
	Int16 => i16,
	Int32 => i32,
	Int64 => i64,
	Int128 => i128,
	Uint8 => u8,
	Uint16 => u16,
	Uint32 => u32,
	Uint64 => u64,
]);

impl Answer for f64 {
	fn answer(
		self,
		_arith: &ArithContext,
		target: &ValueType,
		_fragment: &Fragment,
	) -> Result<Option<Value>, ValueError> {
		Ok(match target {
			ValueType::Float64 => Some(self.to_value()),
			_ => None,
		})
	}
}

impl Answer for Decimal {
	fn answer(
		self,
		arith: &ArithContext,
		target: &ValueType,
		fragment: &Fragment,
	) -> Result<Option<Value>, ValueError> {
		if !matches!(target, ValueType::Decimal { .. }) {
			return Ok(None);
		}
		Ok(Some(match arith.fit_family(self, target, || fragment.clone())? {
			Some(fitted) => Value::Decimal(fitted),
			None => Value::none(),
		}))
	}
}

fn operand<T: Operand>((value, declared): (&Value, &ValueType)) -> Option<Option<T>> {
	match value {
		Value::None {
			..
		} => Some(None),
		value => T::of(value, declared).map(Some),
	}
}

fn run<L, R>(
	arith: &ArithContext,
	op: ArithOp,
	left: (&Value, &ValueType),
	right: (&Value, &ValueType),
	target: &ValueType,
	fragment: &Fragment,
) -> Result<Option<Value>, ValueError>
where
	L: Operand + Promote<R>,
	R: Operand + IsNumber,
	<L as Promote<R>>::Output: Answer + SafeAdd + SafeSub + SafeMul + SafeDiv + SafeRemainder,
{
	let (Some(left), Some(right)) = (operand::<L>(left), operand::<R>(right)) else {
		return Ok(None);
	};
	let (Some(left), Some(right)) = (left, right) else {
		return Ok(Some(Value::none()));
	};
	let lazy = || fragment.clone();
	let computed = match op {
		ArithOp::Add => arith.add(&left, &right, lazy)?,
		ArithOp::Sub => arith.sub(&left, &right, lazy)?,
		ArithOp::Mul => arith.mul(&left, &right, lazy)?,
		ArithOp::Div => arith.div(&left, &right, lazy)?,
		ArithOp::Rem => arith.remainder(&left, &right, lazy)?,
	};
	match computed {
		Some(value) => value.answer(arith, target, fragment),
		None => Ok(Some(Value::none())),
	}
}

macro_rules! pick_run {
	($left:expr, $right:expr, [$($pattern:pat => $native:ty),* $(,)?], $all:tt) => {
		match $left {
			$($pattern => pick_run!(@right $native, $right, $all),)*
			_ => None,
		}
	};
	(@right $left:ty, $right:expr, [$($pattern:pat => $native:ty),* $(,)?]) => {
		match $right {
			$($pattern => Some(run::<$left, $native> as Run),)*
			_ => None,
		}
	};
}

macro_rules! numeric_pairs {
	($left:expr, $right:expr, $all:tt) => {
		pick_run!($left, $right, $all, $all)
	};
}

fn run_of(left: &ValueType, right: &ValueType) -> Option<Run> {
	numeric_pairs!(left, right, [
		ValueType::Float32 => f32,
		ValueType::Float64 => f64,
		ValueType::Int8 => i8,
		ValueType::Int16 => i16,
		ValueType::Int32 => i32,
		ValueType::Int64 => i64,
		ValueType::Int128 => i128,
		ValueType::Uint8 => u8,
		ValueType::Uint16 => u16,
		ValueType::Uint32 => u32,
		ValueType::Uint64 => u64,
		ValueType::Uint128 => u128,
		ValueType::Decimal { .. } => Decimal,
	])
}

fn passes(shape: &Shape, value: &Value) -> bool {
	match (shape, value) {
		(
			_,
			Value::None {
				..
			},
		) => true,
		(Shape::Typed(inner), value) => discriminant(&value.get_type()) == discriminant(inner),
		_ => false,
	}
}

impl Arith {
	pub(crate) fn bind(op: ArithOp, left: &Shape, right: &Shape, declared: &ValueType) -> Self {
		match (left, right) {
			(Shape::Untyped, Shape::Typed(_)) | (Shape::Typed(_), Shape::Untyped) => Arith::Untyped,
			(Shape::Typed(left), Shape::Typed(right)) => {
				let target = arith_target(op, left.clone(), right.clone());
				match run_of(left, right) {
					Some(run) if &target == declared => Arith::Scalar(Scalar {
						run,
						left: left.clone(),
						right: right.clone(),
						target,
					}),
					_ => Arith::Kernel,
				}
			}
			_ => Arith::Kernel,
		}
	}

	pub(crate) fn eval(
		&self,
		arith: &ArithContext,
		op: ArithOp,
		(left, left_shape): (&Value, &Shape),
		(right, right_shape): (&Value, &Shape),
		fragment: &Fragment,
	) -> Result<Option<Value>, ValueError> {
		match self {
			Arith::Kernel => Ok(None),
			Arith::Untyped => {
				Ok((passes(left_shape, left) && passes(right_shape, right)).then(Value::none))
			}
			Arith::Scalar(scalar) => (scalar.run)(
				arith,
				op,
				(left, &scalar.left),
				(right, &scalar.right),
				&scalar.target,
				fragment,
			),
		}
	}
}

pub(crate) fn out_of_range(target: ValueType, fragment: &Fragment) -> ValueError {
	TypeError::NumberOutOfRange {
		target,
		fragment: fragment.clone(),
		descriptor: None,
	}
	.into()
}

macro_rules! negate_signed {
	($value:expr, $variant:ident, $fragment:expr) => {
		match $value.checked_neg() {
			Some(negated) => Value::$variant(negated),
			None => return Err(out_of_range(ValueType::$variant, $fragment)),
		}
	};
}

macro_rules! negate_unsigned {
	($value:expr, $signed:ty, $variant:ident, $fragment:expr) => {
		match *$value > <$signed>::MIN.unsigned_abs() {
			true => return Err(out_of_range(ValueType::$variant, $fragment)),
			false => Value::$variant((*$value as $signed).wrapping_neg()),
		}
	};
}

pub(crate) fn prefix_value(
	operator: &PrefixOperator,
	value: &Value,
	shape: &Shape,
	fragment: &Fragment,
) -> Result<Option<Value>, ValueError> {
	let Shape::Typed(declared) = shape else {
		return Ok(None);
	};
	let minus = match operator {
		PrefixOperator::Minus(_) => true,
		PrefixOperator::Plus(_) => false,
		PrefixOperator::Not(_) => return Ok(None),
	};
	Ok(Some(match (value, declared, minus) {
		(
			Value::None {
				..
			},
			_,
			_,
		) => Value::none(),
		(Value::Float32(value), ValueType::Float32, true) => (-value.value()).to_value(),
		(Value::Float32(value), ValueType::Float32, false) => value.value().to_value(),
		(Value::Float64(value), ValueType::Float64, true) => (-value.value()).to_value(),
		(Value::Float64(value), ValueType::Float64, false) => value.value().to_value(),
		(Value::Int8(value), ValueType::Int8, true) => negate_signed!(value, Int8, fragment),
		(Value::Int16(value), ValueType::Int16, true) => negate_signed!(value, Int16, fragment),
		(Value::Int32(value), ValueType::Int32, true) => negate_signed!(value, Int32, fragment),
		(Value::Int64(value), ValueType::Int64, true) => negate_signed!(value, Int64, fragment),
		(Value::Int128(value), ValueType::Int128, true) => negate_signed!(value, Int128, fragment),
		(Value::Uint8(value), ValueType::Uint8, true) => negate_unsigned!(value, i8, Int8, fragment),
		(Value::Uint16(value), ValueType::Uint16, true) => negate_unsigned!(value, i16, Int16, fragment),
		(Value::Uint32(value), ValueType::Uint32, true) => negate_unsigned!(value, i32, Int32, fragment),
		(Value::Uint64(value), ValueType::Uint64, true) => negate_unsigned!(value, i64, Int64, fragment),
		(Value::Uint128(value), ValueType::Uint128, true) => {
			negate_unsigned!(value, i128, Int128, fragment)
		}
		(Value::Int8(_), ValueType::Int8, false)
		| (Value::Int16(_), ValueType::Int16, false)
		| (Value::Int32(_), ValueType::Int32, false)
		| (Value::Int64(_), ValueType::Int64, false)
		| (Value::Int128(_), ValueType::Int128, false)
		| (Value::Uint8(_), ValueType::Uint8, false)
		| (Value::Uint16(_), ValueType::Uint16, false)
		| (Value::Uint32(_), ValueType::Uint32, false)
		| (Value::Uint64(_), ValueType::Uint64, false)
		| (Value::Uint128(_), ValueType::Uint128, false) => value.clone(),
		(
			Value::Decimal(_),
			ValueType::Decimal {
				..
			},
			minus,
		) => match (Decimal::of(value, declared), minus) {
			(Some(fitted), true) => Value::Decimal(fitted.negate()),
			(Some(fitted), false) => Value::Decimal(fitted),
			(None, _) => return Ok(None),
		},
		_ => return Ok(None),
	}))
}

pub(crate) enum Whole {
	Signed(i128),
	Unsigned(u128),
}

impl Whole {
	fn of(value: &Value, shape: &Shape) -> Option<Self> {
		let Shape::Typed(declared) = shape else {
			return None;
		};
		Some(match (value, declared) {
			(Value::Int8(value), ValueType::Int8) => Whole::Signed(i128::from(*value)),
			(Value::Int16(value), ValueType::Int16) => Whole::Signed(i128::from(*value)),
			(Value::Int32(value), ValueType::Int32) => Whole::Signed(i128::from(*value)),
			(Value::Int64(value), ValueType::Int64) => Whole::Signed(i128::from(*value)),
			(Value::Int128(value), ValueType::Int128) => Whole::Signed(*value),
			(Value::Uint8(value), ValueType::Uint8) => Whole::Unsigned(u128::from(*value)),
			(Value::Uint16(value), ValueType::Uint16) => Whole::Unsigned(u128::from(*value)),
			(Value::Uint32(value), ValueType::Uint32) => Whole::Unsigned(u128::from(*value)),
			(Value::Uint64(value), ValueType::Uint64) => Whole::Unsigned(u128::from(*value)),
			(Value::Uint128(value), ValueType::Uint128) => Whole::Unsigned(*value),
			_ => return None,
		})
	}

	pub(crate) fn order(&self, other: &Whole) -> Ordering {
		match (self, other) {
			(Whole::Signed(left), Whole::Signed(right)) => left.cmp(right),
			(Whole::Unsigned(left), Whole::Unsigned(right)) => left.cmp(right),
			(Whole::Signed(left), Whole::Unsigned(right)) => match u128::try_from(*left) {
				Ok(left) => left.cmp(right),
				Err(_) => Ordering::Less,
			},
			(Whole::Unsigned(left), Whole::Signed(right)) => match u128::try_from(*right) {
				Ok(right) => left.cmp(&right),
				Err(_) => Ordering::Greater,
			},
		}
	}
}

pub(crate) fn compare_whole(
	op: &BinaryOp,
	(left, left_shape): (&Value, &Shape),
	(right, right_shape): (&Value, &Shape),
) -> Result<Option<bool>, ValueError> {
	let (Some(left), Some(right)) = (Whole::of(left, left_shape), Whole::of(right, right_shape)) else {
		return Ok(None);
	};
	let order = left.order(&right);
	Ok(Some(match op {
		BinaryOp::Equal => order.is_eq(),
		BinaryOp::NotEqual => order.is_ne(),
		BinaryOp::LessThan => order.is_lt(),
		BinaryOp::LessThanEqual => order.is_le(),
		BinaryOp::GreaterThan => order.is_gt(),
		BinaryOp::GreaterThanEqual => order.is_ge(),
		other => return Err(internal_error!("{:?} is not a comparison", other)),
	}))
}
