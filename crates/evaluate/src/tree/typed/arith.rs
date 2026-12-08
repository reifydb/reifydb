// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_schema::FieldRef;
use reifydb_codec::row::view::{Row, RowSlot};
use reifydb_core::{
	expression::compound::PrefixOperator,
	internal_error,
	value::column::arith::{ArithOp, context::ArithContext},
};
use reifydb_value::{
	error::ValueError,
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
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		value_type::ValueType,
	},
};

use crate::tree::{
	Node,
	cell::{Shape, cell, value_at},
	eval::{
		arith::{Scalar, out_of_range},
		arith_kernel, assert_declared,
	},
	typed::{Eval, Typed, lower, native::Native},
};

enum Step<P> {
	None,
	Wide(P),
	Answered(Value),
}

type Steps<P> = Box<dyn Fn(&Row) -> Result<Step<P>, ValueError> + Send + Sync>;

trait Operand: Sized {
	type Typed: Native;

	fn operand(typed: &Self::Typed, declared: &ValueType) -> Option<Self>;
}

macro_rules! impl_operand_int {
	($($native:ty),* $(,)?) => {
		$(
			impl Operand for $native {
				type Typed = $native;

				fn operand(typed: &Self::Typed, _declared: &ValueType) -> Option<Self> {
					Some(*typed)
				}
			}
		)*
	};
}

impl_operand_int!(i8, i16, i32, i64, i128, u8, u16, u32, u64, u128);

impl Operand for f32 {
	type Typed = OrderedF32;

	fn operand(typed: &Self::Typed, _declared: &ValueType) -> Option<Self> {
		Some(typed.value())
	}
}

impl Operand for f64 {
	type Typed = OrderedF64;

	fn operand(typed: &Self::Typed, _declared: &ValueType) -> Option<Self> {
		Some(typed.value())
	}
}

impl Operand for Decimal {
	type Typed = Decimal;

	fn operand(typed: &Self::Typed, declared: &ValueType) -> Option<Self> {
		match declared {
			ValueType::Decimal {
				precision,
				scale,
			} => typed.fits(precision.value(), scale.value()),
			_ => None,
		}
	}
}

fn narrow<P, T, F>(steps: Steps<P>, convert: F) -> Eval<T>
where
	P: 'static,
	T: Native,
	F: Fn(P) -> Result<Option<T>, ValueError> + Send + Sync + 'static,
{
	Box::new(move |row: &Row| match steps(row)? {
		Step::None => Ok(None),
		Step::Wide(wide) => convert(wide),
		Step::Answered(Value::None {
			..
		}) => Ok(None),
		Step::Answered(value) => match T::of(&value) {
			Some(answered) => Ok(Some(answered)),
			None => Err(internal_error!(
				"an arithmetic kernel answered a value of type {}",
				value.get_type()
			)),
		},
	})
}

trait Wide: Sized + Send + Sync + 'static {
	fn finish(steps: Steps<Self>, target: &ValueType, context: &ArithContext, fragment: &Fragment)
	-> Option<Typed>;
}

macro_rules! impl_wide_int {
	($wide:ty, $own:ident, [$($variant:ident => $native:ty),* $(,)?]) => {
		impl Wide for $wide {
			fn finish(
				steps: Steps<Self>,
				target: &ValueType,
				_context: &ArithContext,
				_fragment: &Fragment,
			) -> Option<Typed> {
				match target {
					ValueType::$own => Some(Typed::$own(narrow(steps, |wide: $wide| Ok(Some(wide))))),
					$(
						ValueType::$variant => Some(Typed::$variant(narrow(steps, |wide: $wide| {
							Ok(Some(<$wide as SafeConvert<$native>>::saturating_convert(wide)))
						}))),
					)*
					_ => None,
				}
			}
		}
	};
}

impl_wide_int!(i128, Int128, [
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

impl_wide_int!(u128, Uint128, [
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

impl Wide for f64 {
	fn finish(
		steps: Steps<Self>,
		target: &ValueType,
		_context: &ArithContext,
		_fragment: &Fragment,
	) -> Option<Typed> {
		match target {
			ValueType::Float64 => {
				Some(Typed::Float64(narrow(steps, |wide: f64| Ok(OrderedF64::try_from(wide).ok()))))
			}
			_ => None,
		}
	}
}

impl Wide for Decimal {
	fn finish(
		steps: Steps<Self>,
		target: &ValueType,
		context: &ArithContext,
		fragment: &Fragment,
	) -> Option<Typed> {
		if !matches!(target, ValueType::Decimal { .. }) {
			return None;
		}
		let (target, context, fragment) = (target.clone(), context.clone(), fragment.clone());
		Some(Typed::Decimal(narrow(steps, move |wide: Decimal| {
			context.fit_family(wide, &target, || fragment.clone())
		})))
	}
}

struct Side {
	shape: Shape,
	field: FieldRef,
	none: Value,
}

impl Side {
	fn of(node: &Node) -> Self {
		Self {
			shape: node.shape.clone(),
			field: node.field.clone(),
			none: node.none.clone(),
		}
	}
}

struct Kernel {
	op: ArithOp,
	context: ArithContext,
	fragment: Fragment,
	left: Side,
	right: Side,
	field: FieldRef,
}

impl Kernel {
	fn run(&self, left: Option<Value>, right: Option<Value>) -> Result<Value, ValueError> {
		let left = cell(&self.left.shape, &self.left.field, left.unwrap_or_else(|| self.left.none.clone()))?;
		let right =
			cell(&self.right.shape, &self.right.field, right.unwrap_or_else(|| self.right.none.clone()))?;
		let column = arith_kernel(self.op, &self.context, &left, &right, &self.fragment)?;
		assert_declared("arithmetic", &self.fragment, &column.0, &self.field);
		value_at(&column)
	}
}

fn operand<O: Operand>(typed: &Option<O::Typed>, declared: &ValueType) -> Option<Option<O>> {
	match typed {
		None => Some(None),
		Some(typed) => O::operand(typed, declared).map(Some),
	}
}

fn pair<L, R>(
	node: &Node,
	op: ArithOp,
	scalar: &Scalar,
	(left, right): (&Node, &Node),
	context: &ArithContext,
	fragment: &Fragment,
	slots: &[RowSlot],
) -> Option<Typed>
where
	L: Operand + Promote<R>,
	R: Operand + IsNumber,
	<L as Promote<R>>::Output: Wide + IsNumber + SafeAdd + SafeSub + SafeMul + SafeDiv + SafeRemainder,
{
	let left_eval = L::Typed::unwrap(lower(left, slots)?)?;
	let right_eval = R::Typed::unwrap(lower(right, slots)?)?;
	let kernel = Kernel {
		op,
		context: context.clone(),
		fragment: fragment.clone(),
		left: Side::of(left),
		right: Side::of(right),
		field: node.field.clone(),
	};
	let (left_declared, right_declared) = (scalar.left.clone(), scalar.right.clone());
	let steps: Steps<<L as Promote<R>>::Output> = Box::new(move |row: &Row| {
		let left = left_eval(row)?;
		let right = right_eval(row)?;
		let (Some(left_operand), Some(right_operand)) =
			(operand::<L>(&left, &left_declared), operand::<R>(&right, &right_declared))
		else {
			return Ok(Step::Answered(
				kernel.run(left.map(Native::into_value), right.map(Native::into_value))?,
			));
		};
		let (Some(left_operand), Some(right_operand)) = (left_operand, right_operand) else {
			return Ok(Step::None);
		};
		let lazy = || kernel.fragment.clone();
		let computed = match op {
			ArithOp::Add => kernel.context.add(&left_operand, &right_operand, lazy)?,
			ArithOp::Sub => kernel.context.sub(&left_operand, &right_operand, lazy)?,
			ArithOp::Mul => kernel.context.mul(&left_operand, &right_operand, lazy)?,
			ArithOp::Div => kernel.context.div(&left_operand, &right_operand, lazy)?,
			ArithOp::Rem => kernel.context.remainder(&left_operand, &right_operand, lazy)?,
		};
		Ok(match computed {
			Some(wide) => Step::Wide(wide),
			None => Step::None,
		})
	});
	<L as Promote<R>>::Output::finish(steps, &scalar.target, context, fragment)
}

macro_rules! pick_pair {
	($left:expr, $right:expr, $args:tt, [$($pattern:pat => $native:ty),* $(,)?], $all:tt) => {
		match $left {
			$($pattern => pick_pair!(@right $native, $right, $args, $all),)*
			_ => None,
		}
	};
	(@right $left:ty, $right:expr, $args:tt, [$($pattern:pat => $native:ty),* $(,)?]) => {
		match $right {
			$($pattern => pair::<$left, $native> $args,)*
			_ => None,
		}
	};
}

pub(super) fn arith(
	node: &Node,
	op: ArithOp,
	scalar: &Scalar,
	operands: (&Node, &Node),
	context: &ArithContext,
	fragment: &Fragment,
	slots: &[RowSlot],
) -> Option<Typed> {
	pick_pair!(
		&scalar.left,
		&scalar.right,
		(node, op, scalar, operands, context, fragment, slots),
		[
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
		],
		[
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
		]
	)
}

macro_rules! negate {
	($inner:expr, $minus:expr, $out:expr, $fragment:expr,
		signed [$($signed:ident),*],
		unsigned [$($unsigned:ident => $narrow:ty, $target:ident),*],
		float [$($float:ident => $ordered:ty),*]) => {
		match ($inner, $minus) {
			$(
				(Typed::$signed(eval), true) if matches!($out, ValueType::$signed) => {
					let fragment = $fragment;
					Some(Typed::$signed(Box::new(move |row: &Row| {
						eval(row)?
							.map(|value| {
								value.checked_neg()
									.ok_or_else(|| out_of_range(ValueType::$signed, &fragment))
							})
							.transpose()
					})))
				}
				(Typed::$signed(eval), false) if matches!($out, ValueType::$signed) => Some(Typed::$signed(eval)),
			)*
			$(
				(Typed::$unsigned(eval), true) if matches!($out, ValueType::$target) => {
					let fragment = $fragment;
					Some(Typed::$target(Box::new(move |row: &Row| {
						eval(row)?
							.map(|value| match value > <$narrow>::MIN.unsigned_abs() {
								true => Err(out_of_range(ValueType::$target, &fragment)),
								false => Ok((value as $narrow).wrapping_neg()),
							})
							.transpose()
					})))
				}
				(Typed::$unsigned(eval), false) if matches!($out, ValueType::$unsigned) => {
					Some(Typed::$unsigned(eval))
				}
			)*
			$(
				(Typed::$float(eval), true) if matches!($out, ValueType::$float) => {
					Some(Typed::$float(Box::new(move |row: &Row| {
						Ok(eval(row)?.and_then(|value| <$ordered>::try_from(-value.value()).ok()))
					})))
				}
				(Typed::$float(eval), false) if matches!($out, ValueType::$float) => Some(Typed::$float(eval)),
			)*
			_ => None,
		}
	};
}

pub(super) fn prefix(
	operator: &PrefixOperator,
	inner: &Node,
	out: &ValueType,
	fragment: &Fragment,
	slots: &[RowSlot],
) -> Option<Typed> {
	let minus = match operator {
		PrefixOperator::Minus(_) => true,
		PrefixOperator::Plus(_) => false,
		PrefixOperator::Not(_) => return None,
	};
	negate!(
		lower(inner, slots)?,
		minus,
		out,
		fragment.clone(),
		signed [Int8, Int16, Int32, Int64, Int128],
		unsigned [Uint8 => i8, Int8, Uint16 => i16, Int16, Uint32 => i32, Int32, Uint64 => i64, Int64, Uint128 => i128, Int128],
		float [Float32 => OrderedF32, Float64 => OrderedF64]
	)
}
