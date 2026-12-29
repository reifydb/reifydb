// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use reifydb_model::{
	error::diagnostic::operation,
	metrics::heap::HeapSize,
	value::group::{GroupId, GroupSlots},
};
use reifydb_routine_abi::{
	Accumulator, Arity, Function, FunctionKind, LiteralArgument, LiteralKind, Routine, RoutineInfo,
	context::FunctionContext, error::RoutineError, literal_arguments::LiteralArguments,
};
use reifydb_value::{
	error,
	fragment::Fragment,
	value::{
		Value,
		digest::{Digest, DigestError, literal::parse_accuracy},
		value_type::{ValueType, field::FieldType, scalar::ScalarType, type_spec::TypeSpec},
	},
};

use crate::function::math::sum::value::optional_if_none;

pub struct StatsDigest {
	info: RoutineInfo,
}

impl Default for StatsDigest {
	fn default() -> Self {
		Self::new()
	}
}

impl StatsDigest {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("stats::digest"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for StatsDigest {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, _args: &[Value]) -> Result<Value, RoutineError> {
		Err(RoutineError::FunctionExecutionFailed {
			function: ctx.fragment.clone(),
			reason: "stats::digest is only supported inside window or aggregate".to_string(),
		})
	}
}

impl Function for StatsDigest {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Aggregate]
	}

	fn arity(&self) -> Arity {
		Arity::Any
	}

	fn accumulator_output(
		&self,
		call: &Fragment,
		input: &FieldType,
		literals: &[LiteralArgument],
	) -> Result<FieldType, RoutineError> {
		let accuracy = match literals {
			[literal] => Some(accuracy_literal(literal)?),
			_ => None,
		};
		let output = match (&input.value_type, accuracy) {
			(
				ValueType::Digest {
					inner,
					accuracy,
				},
				_,
			) => ValueType::Digest {
				inner: *inner,
				accuracy: *accuracy,
			},
			(ValueType::Any, Some(accuracy)) => ValueType::Digest {
				inner: None,
				accuracy,
			},
			(inner, Some(accuracy)) => digest_type(inner_type(call, inner)?, accuracy),
			(_, None) => {
				return Err(error!(operation::aggregate_accuracy_required(call.clone(), call.text()))
					.into());
			}
		};
		Ok(FieldType {
			optional: input.optional,
			..FieldType::from(output)
		})
	}

	fn accumulator(
		&self,
		ctx: &mut FunctionContext<'_>,
		literals: &[LiteralArgument],
	) -> Result<Option<Box<dyn Accumulator>>, RoutineError> {
		let accuracy = match literals {
			[] => None,
			[literal] => Some(accuracy_literal(literal)?),
			_ => {
				return Err(RoutineError::FunctionArityMismatch {
					function: ctx.fragment.clone(),
					expected: 2,
					actual: literals.len() + 1,
				});
			}
		};
		let declared = match ctx.input_types.first().map(|spec| &spec.value_type) {
			Some(ValueType::Digest {
				inner: Some(inner),
				accuracy,
			}) => Some((*inner, *accuracy)),
			_ => None,
		};
		Ok(Some(Box::new(DigestAccumulator {
			function: ctx.fragment.clone(),
			accuracy,
			seen: None,
			declared,
			digests: GroupSlots::new(),
		})))
	}

	fn literal_arguments_max(&self) -> LiteralArguments {
		LiteralArguments::new(1)
	}
}

fn accuracy_literal(literal: &LiteralArgument) -> Result<u32, RoutineError> {
	let parsed = match literal.kind {
		LiteralKind::Number => parse_accuracy(literal.fragment.text()),
		LiteralKind::None
		| LiteralKind::Bool
		| LiteralKind::Text
		| LiteralKind::Temporal
		| LiteralKind::Duration => Err(DigestError::AccuracyNotANumber),
	};
	parsed.map_err(|failure| {
		let fragment = literal.fragment.clone();
		let diagnostic = match failure {
			DigestError::AccuracyOutOfRange => operation::aggregate_accuracy_out_of_range(fragment),
			DigestError::AccuracyNotWholePpm => operation::aggregate_accuracy_not_whole_ppm(fragment),
			DigestError::AccuracyNotANumber => operation::aggregate_accuracy_not_a_number(fragment),
			other => {
				return RoutineError::FunctionExecutionFailed {
					function: fragment,
					reason: other.to_string(),
				};
			}
		};
		RoutineError::from(error!(diagnostic))
	})
}

fn input_error(function: &Fragment, failure: DigestError) -> RoutineError {
	let fragment = function.clone();
	let diagnostic = match failure {
		DigestError::UnsupportedInnerType {
			inner,
		} => operation::aggregate_digest_unsupported_input(fragment, function.text(), inner.value_type()),
		DigestError::InputTypeMismatch {
			expected,
			actual,
		} => operation::aggregate_digest_input_mismatch(fragment, expected.value_type(), actual),
		DigestError::MergeMismatch {
			left_inner,
			left_accuracy,
			right_inner,
			right_accuracy,
		} => operation::aggregate_digest_merge_mismatch(
			fragment,
			digest_type(left_inner, left_accuracy),
			digest_type(right_inner, right_accuracy),
		),
		DigestError::DurationMonthPart => operation::aggregate_digest_month_part(fragment),
		DigestError::DurationConversion(conversion) => return RoutineError::from(conversion),
		other => {
			return RoutineError::FunctionExecutionFailed {
				function: fragment,
				reason: other.to_string(),
			};
		}
	};
	RoutineError::from(error!(diagnostic))
}

fn digest_type(inner: ScalarType, accuracy: u32) -> ValueType {
	ValueType::digest(inner, accuracy)
}

fn inner_type(function: &Fragment, ty: &ValueType) -> Result<ScalarType, RoutineError> {
	ScalarType::try_from(ty).map_err(|refused| {
		RoutineError::from(error!(operation::aggregate_digest_unsupported_input(
			function.clone(),
			function.text(),
			refused.0
		)))
	})
}

struct DigestAccumulator {
	function: Fragment,
	accuracy: Option<u32>,
	seen: Option<(ScalarType, u32)>,
	declared: Option<(ScalarType, u32)>,
	digests: GroupSlots<Option<Digest>>,
}

impl DigestAccumulator {
	fn create(&mut self, inner: ScalarType, accuracy: u32) -> Result<Digest, RoutineError> {
		let (inner, accuracy) = self.seen.unwrap_or((inner, accuracy));
		let digest = Digest::new(inner, accuracy).map_err(|failure| input_error(&self.function, failure))?;
		self.seen = Some((digest.inner(), digest.accuracy()));
		Ok(digest)
	}

	fn add(&mut self, slot: &mut Option<Digest>, value: &Value) -> Result<(), RoutineError> {
		if let Value::Digest(part) = value {
			return self.merge(slot, part);
		}
		let Some(accuracy) = self.accuracy else {
			return Err(error!(operation::aggregate_accuracy_required(
				self.function.clone(),
				self.function.text()
			))
			.into());
		};
		let digest = match slot {
			Some(digest) => digest,
			None => {
				let inner = inner_type(&self.function, &value.get_type())?;
				slot.insert(self.create(inner, accuracy)?)
			}
		};
		digest.add_value(value).map_err(|failure| input_error(&self.function, failure))
	}

	fn merge(&mut self, slot: &mut Option<Digest>, part: &Digest) -> Result<(), RoutineError> {
		if self.accuracy.is_some() {
			return Err(error!(operation::aggregate_accuracy_from_digest_type(
				self.function.clone(),
				self.function.text()
			))
			.into());
		}
		let digest = match slot {
			Some(digest) => digest,
			None => slot.insert(self.create(part.inner(), part.accuracy())?),
		};
		digest.merge(part).map_err(|failure| input_error(&self.function, failure))
	}
}

impl Accumulator for DigestAccumulator {
	fn heap_size(&self) -> usize {
		self.digests.heap_size()
	}

	fn update(&mut self, gid: GroupId, args: &[Value]) -> Result<(), RoutineError> {
		let value = &args[0];
		if let Value::None {
			inner: ValueType::Digest {
				inner: Some(inner),
				accuracy,
			},
		} = value && self.seen.is_none()
		{
			self.seen = Some((*inner, *accuracy));
		}
		let mut slot = self.digests.remove(gid).flatten();
		match value {
			Value::None {
				..
			} => {}
			Value::Digest(part) => self.merge(&mut slot, part)?,
			other => self.add(&mut slot, other)?,
		}
		self.digests.insert(gid, slot);
		Ok(())
	}

	fn finalize(&mut self) -> Result<(TypeSpec, Vec<(GroupId, Value)>), RoutineError> {
		let digests = mem::take(&mut self.digests);
		let output = match (self.seen.take().or_else(|| self.declared.take()), self.accuracy) {
			(Some((inner, accuracy)), _) => digest_type(inner, accuracy),
			(None, Some(accuracy)) => digest_type(ScalarType::Float64, accuracy),
			(None, None) => {
				return Err(error!(operation::aggregate_accuracy_required(
					self.function.clone(),
					self.function.text()
				))
				.into());
			}
		};
		let values: Vec<(GroupId, Value)> = digests
			.into_iter()
			.map(|(group, digest)| match digest {
				Some(digest) => (group, Value::Digest(Box::new(digest))),
				None => (group, Value::none_of(output.clone())),
			})
			.collect();
		Ok((optional_if_none(output, &values), values))
	}
}
