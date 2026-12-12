// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	internal_error,
	value::arith::context::{ArithContext, Overflow},
};
use reifydb_routine_abi::{context::FunctionContext, error::RoutineError};
use reifydb_value::{
	error::{BinaryOp, TypeError, ValueError},
	fragment::Fragment,
	value::{
		Value,
		decimal::{
			Decimal,
			arith::{ArithOp, arith_target},
		},
		is::IsNumber,
		number::{
			promote::Promote,
			safe::{
				add::SafeAdd, convert::SafeConvert, div::SafeDiv, mul::SafeMul,
				remainder::SafeRemainder, sub::SafeSub,
			},
		},
		to_value::ToValue,
		value_type::{ValueType, input_types::InputTypes, type_spec::TypeSpec},
	},
};

use crate::function::{
	math::{
		arith::dispatch::{BasicStrategy, arith_target as fallback_target},
		value::{coerce_value, declared_value_type, ensure_numeric_value, is_none},
	},
	support::numeric::{finite, finite_f32},
};

pub(crate) struct Answer {
	value: Value,
	computed: Option<f64>,
}

impl Answer {
	fn of(value: Value) -> Self {
		Self {
			value,
			computed: None,
		}
	}

	pub(crate) fn value(self) -> Value {
		self.value
	}

	pub(crate) fn finite(self, function: &Fragment) -> Result<Value, RoutineError> {
		match (self.computed, &self.value) {
			(Some(computed), _) => {
				finite(function, computed)?;
			}
			(None, Value::Float64(value)) => {
				finite(function, value.value())?;
			}
			(None, Value::Float32(value)) => {
				finite_f32(function, value.value())?;
			}
			_ => {}
		}
		Ok(self.value)
	}
}

enum Cell {
	Undefined,
	Whole(Value),
	Float(f64),
}

struct Kernel {
	target: ValueType,
	cell: Cell,
}

impl Kernel {
	fn answer(self) -> Answer {
		match self.cell {
			Cell::Undefined => Answer::of(Value::none_of(self.target)),
			Cell::Whole(value) => Answer::of(value),
			Cell::Float(computed) => Answer {
				value: computed.to_value(),
				computed: Some(computed),
			},
		}
	}

	fn undefined_quotient_as_none(self, op: ArithOp) -> Self {
		match self.cell {
			Cell::Float(computed) if op == ArithOp::Div && computed.is_nan() => Self {
				target: self.target,
				cell: Cell::Undefined,
			},
			cell => Self {
				target: self.target,
				cell,
			},
		}
	}
}

trait Operand: Sized {
	fn of(value: &Value) -> Option<Self>;
}

macro_rules! impl_operand {
	($($variant:ident => $native:ty),* $(,)?) => {
		$(
			impl Operand for $native {
				fn of(value: &Value) -> Option<Self> {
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

impl Operand for Decimal {
	fn of(value: &Value) -> Option<Self> {
		match value {
			Value::Decimal(value) => Some(value.clone()),
			_ => None,
		}
	}
}

impl Operand for f32 {
	fn of(value: &Value) -> Option<Self> {
		match value {
			Value::Float32(value) => Some(value.value()),
			_ => None,
		}
	}
}

impl Operand for f64 {
	fn of(value: &Value) -> Option<Self> {
		match value {
			Value::Float64(value) => Some(value.value()),
			_ => None,
		}
	}
}

trait Computed: Sized {
	fn cell(
		self,
		arith: &ArithContext,
		target: &ValueType,
		fragment: &Fragment,
	) -> Result<Option<Cell>, ValueError>;
}

macro_rules! impl_wide_computed {
	($wide:ty, $own:ident, [$($variant:ident => $native:ty),* $(,)?]) => {
		impl Computed for $wide {
			fn cell(
				self,
				_arith: &ArithContext,
				target: &ValueType,
				_fragment: &Fragment,
			) -> Result<Option<Cell>, ValueError> {
				Ok(Some(Cell::Whole(match target {
					ValueType::$own => Value::$own(self),
					$(
						ValueType::$variant => {
							Value::$variant(<$wide as SafeConvert<$native>>::saturating_convert(self))
						}
					)*
					_ => return Ok(None),
				})))
			}
		}
	};
}

impl_wide_computed!(i128, Int128, [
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

impl_wide_computed!(u128, Uint128, [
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

impl Computed for f64 {
	fn cell(
		self,
		_arith: &ArithContext,
		target: &ValueType,
		_fragment: &Fragment,
	) -> Result<Option<Cell>, ValueError> {
		Ok(match target {
			ValueType::Float64 => Some(Cell::Float(self)),
			_ => None,
		})
	}
}

impl Computed for Decimal {
	fn cell(
		self,
		arith: &ArithContext,
		target: &ValueType,
		fragment: &Fragment,
	) -> Result<Option<Cell>, ValueError> {
		Ok(Some(match arith.fit_family(self, target, || fragment.clone())? {
			Some(fitted) => Cell::Whole(Value::Decimal(fitted)),
			None => Cell::Undefined,
		}))
	}
}

type Run = fn(&ArithContext, ArithOp, &Value, &Value, &ValueType, &Fragment) -> Result<Option<Cell>, ValueError>;

fn run<L, R>(
	arith: &ArithContext,
	op: ArithOp,
	left: &Value,
	right: &Value,
	target: &ValueType,
	fragment: &Fragment,
) -> Result<Option<Cell>, ValueError>
where
	L: Operand + Promote<R>,
	R: Operand + IsNumber,
	<L as Promote<R>>::Output: Computed + SafeAdd + SafeSub + SafeMul + SafeDiv + SafeRemainder,
{
	let (Some(left), Some(right)) = (L::of(left), R::of(right)) else {
		return Ok(None);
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
		Some(value) => value.cell(arith, target, fragment),
		None => Ok(Some(Cell::Undefined)),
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

fn preamble(ctx: &FunctionContext, left: &Value, right: &Value, op: ArithOp) -> Result<Option<Value>, RoutineError> {
	for (argument_index, operand) in [left, right].into_iter().enumerate() {
		if matches!(operand, Value::Any(inner) if is_none(inner)) {
			return Err(
				internal_error!("an Any value can not hold a none, argument {}", argument_index).into()
			);
		}
	}
	ensure_numeric_value(ctx, left, 0)?;
	ensure_numeric_value(ctx, right, 1)?;
	let (left_type, right_type) = (left.get_type(), right.get_type());
	let both_any = left_type == ValueType::Any && right_type == ValueType::Any;
	if matches!(left, Value::Any(_)) || matches!(right, Value::Any(_)) {
		if both_any {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: InputTypes::numeric().expected_at(0).to_vec(),
				actual: TypeSpec::bare(ValueType::Any),
			});
		}
		return Err(ValueError::from(TypeError::BinaryOperatorNotApplicable {
			operator: binary_op(op),
			left: left_type,
			right: right_type,
			fragment: ctx.fragment.clone(),
		})
		.into());
	}
	if both_any {
		return Ok(Some(Value::none()));
	}
	Ok(None)
}

fn binary_op(op: ArithOp) -> BinaryOp {
	match op {
		ArithOp::Add => BinaryOp::Add,
		ArithOp::Sub => BinaryOp::Sub,
		ArithOp::Mul => BinaryOp::Mul,
		ArithOp::Div => BinaryOp::Div,
		ArithOp::Rem => BinaryOp::Rem,
	}
}

fn kernel(
	ctx: &FunctionContext,
	left: &Value,
	right: &Value,
	op: ArithOp,
	overflow: Overflow,
) -> Result<Kernel, RoutineError> {
	let (left_type, right_type) = (declared_value_type(ctx, 0, left), declared_value_type(ctx, 1, right));
	if left_type == ValueType::Any {
		return Ok(Kernel {
			target: right_type,
			cell: Cell::Undefined,
		});
	}
	if right_type == ValueType::Any {
		return Ok(Kernel {
			target: left_type,
			cell: Cell::Undefined,
		});
	}
	let target = arith_target(op, left_type.clone(), right_type.clone());
	if is_none(left) || is_none(right) {
		return Ok(Kernel {
			target,
			cell: Cell::Undefined,
		});
	}
	let no_kernel = || internal_error!("no arith kernel answers {} and {} as {}", left_type, right_type, target);
	let run = run_of(&left_type, &right_type).ok_or_else(no_kernel)?;
	let arith = ArithContext {
		target: None,
		overflow,
	};
	let cell = run(&arith, op, left, right, &target, &ctx.fragment)?.ok_or_else(no_kernel)?;
	Ok(Kernel {
		target,
		cell,
	})
}

fn widened_by_fallback(
	ctx: &FunctionContext,
	computed: Kernel,
	args: &[Value],
	op: ArithOp,
) -> Result<Kernel, RoutineError> {
	if !matches!(computed.target, ValueType::Decimal { .. }) {
		return Ok(computed);
	}
	let target = fallback_target(
		op,
		&declared_value_type(ctx, 0, &args[0]),
		&declared_value_type(ctx, 1, &args[1]),
		Some(&declared_value_type(ctx, 2, &args[2])),
	);
	if target == computed.target {
		return Ok(computed);
	}
	let cell = match computed.cell {
		Cell::Whole(value) => Cell::Whole(coerce_value(ctx, &value, &target)?),
		cell => cell,
	};
	Ok(Kernel {
		target,
		cell,
	})
}

fn is_typed_none(value: &Value) -> bool {
	is_none(value) && value.get_type() != ValueType::Any
}

fn is_overflow(kernel: &Kernel, left: &Value, right: &Value) -> bool {
	matches!(kernel.cell, Cell::Undefined) && !is_typed_none(left) && !is_typed_none(right)
}

pub(crate) fn dispatch_two_value(
	ctx: &mut FunctionContext<'_>,
	args: &[Value],
	op: ArithOp,
	strategy: BasicStrategy,
) -> Result<Answer, RoutineError> {
	if let Some(early) = preamble(ctx, &args[0], &args[1], op)? {
		return Ok(Answer::of(early));
	}
	let overflow = match strategy {
		BasicStrategy::Default => Overflow::Error,
		BasicStrategy::Saturate => Overflow::Saturate,
		BasicStrategy::Wrap => Overflow::Wrap,
		BasicStrategy::None | BasicStrategy::Zero => Overflow::None,
	};
	let computed = kernel(ctx, &args[0], &args[1], op, overflow)?;
	match strategy {
		BasicStrategy::Default | BasicStrategy::Saturate | BasicStrategy::Wrap => Ok(computed.answer()),
		BasicStrategy::None => Ok(computed.undefined_quotient_as_none(op).answer()),
		BasicStrategy::Zero => {
			let computed = computed.undefined_quotient_as_none(op);
			if !is_overflow(&computed, &args[0], &args[1]) {
				return Ok(computed.answer());
			}
			match Value::zero_of(&computed.target) {
				Some(zero) => Ok(Answer::of(zero)),
				None => {
					Err(internal_error!("arith answered {} which has no zero", computed.target)
						.into())
				}
			}
		}
	}
}

pub(crate) fn dispatch_fallback_value(
	ctx: &mut FunctionContext<'_>,
	args: &[Value],
	op: ArithOp,
) -> Result<Answer, RoutineError> {
	ensure_numeric_value(ctx, &args[2], 2)?;
	if let Some(early) = preamble(ctx, &args[0], &args[1], op)? {
		return Ok(Answer::of(early));
	}
	let computed = kernel(ctx, &args[0], &args[1], op, Overflow::None)?;
	let computed = widened_by_fallback(ctx, computed, args, op)?;
	let fallback = match &args[2] {
		Value::None {
			..
		} => Value::none_of(computed.target.clone()),
		value => coerce_value(ctx, value, &computed.target)?,
	};
	if is_overflow(&computed, &args[0], &args[1]) {
		return Ok(Answer::of(fallback));
	}
	Ok(computed.answer())
}

pub(crate) fn dispatch_strict_value(
	ctx: &mut FunctionContext<'_>,
	args: &[Value],
	op: ArithOp,
) -> Result<Answer, RoutineError> {
	let actual = args[2].get_type();
	if actual != ValueType::Utf8 {
		return Err(RoutineError::FunctionInvalidArgumentType {
			function: ctx.fragment.clone(),
			argument_index: 2,
			expected: vec![ValueType::Utf8],
			actual: TypeSpec::bare(actual),
		});
	}
	if let Some(early) = preamble(ctx, &args[0], &args[1], op)? {
		return Ok(Answer::of(early));
	}
	let computed = kernel(ctx, &args[0], &args[1], op, Overflow::None)?;
	if is_overflow(&computed, &args[0], &args[1]) {
		let reason = match &args[2] {
			Value::Utf8(text) => text.clone(),
			_ => String::new(),
		};
		return Err(RoutineError::FunctionExecutionFailed {
			function: ctx.fragment.clone(),
			reason,
		});
	}
	Ok(computed.answer())
}
