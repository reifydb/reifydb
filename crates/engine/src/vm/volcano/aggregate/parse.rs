// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::{
	error::{CoreError, diagnostic::operation},
	expression::{Expression, constant::ConstantExpression, name::display_label, reference::CallExpression},
	value::column::{
		builder::ColumnBuilder,
		factory::none,
		view::group_by::{GroupId, GroupKeyDict},
	},
};
use reifydb_flow::aggregate::{DigestSlots, PERCENTILE_FUNCTION, PercentileCallError, rewrite_aggregate_calls};
use reifydb_routine_abi::{
	LiteralArgument, LiteralKind, context::FunctionContext, error::RoutineError,
	literal_arguments::LiteralArguments, parity, registry::Routines,
};
use reifydb_value::{
	error,
	error::{FunctionErrorKind, TypeError, ValueError},
	fragment::Fragment,
	value::{Value, constraint::arg_count::ArgCount, digest::DigestError, value_type::ValueType},
};

use crate::vm::volcano::{
	aggregate::{AggregateSlot, Projection, SlotCall, SlotInput},
	query::QueryContext,
};

type ParsedKeysAndAggregates = (Vec<String>, Vec<Projection>, Vec<AggregateSlot>, Vec<Expression>);

pub(crate) fn parse_keys_and_aggregates(
	by: &[Expression],
	project: &[Expression],
	routines: &Routines,
	ctx: &QueryContext,
) -> Result<ParsedKeysAndAggregates, ValueError> {
	let mut keys = Vec::new();
	let mut projections = Vec::new();
	let mut inputs = Vec::new();

	for gb in by {
		match gb {
			Expression::Column(c) => {
				keys.push(c.0.name.text().to_string());
				projections.push(Projection::Group {
					column: c.0.name.text().to_string(),
					alias: c.0.name.clone(),
				})
			}
			Expression::AccessSource(access) => {
				keys.push(access.column.name.text().to_string());
				projections.push(Projection::Group {
					column: access.column.name.text().to_string(),
					alias: access.column.name.clone(),
				})
			}

			expr => {
				return Err(error!(operation::aggregate_group_by_not_column(
					expr.full_fragment_owned()
				)));
			}
		}
	}

	let mut calls: Vec<SlotCall> = Vec::new();
	let mut digests = DigestSlots::default();
	let mut slots = Vec::new();
	for p in project {
		let (actual_expr, alias) = match p {
			Expression::Alias(alias_expr) => (alias_expr.expression.as_ref(), alias_expr.alias.0.clone()),
			expr => (expr, display_label(expr)),
		};

		let mut expression = actual_expr.clone();
		let reads = rewrite_aggregate_calls(
			&mut expression,
			&mut |node, origin| match node {
				Expression::Call(call) => Some(SlotCall {
					call: call.clone(),
					name: origin.unwrap_or(call).func.0.clone(),
				}),
				_ => None,
			},
			&mut calls,
			&mut digests,
		)
		.map_err(percentile_call_error)?;
		if reads.is_none_or(|reads| reads == 0) {
			return Err(error!(operation::aggregate_map_without_aggregate(
				actual_expr.full_fragment_owned()
			)));
		}
		for slot_call in &calls[slots.len()..] {
			slots.push(aggregate_slot(&slot_call.call, &slot_call.name, routines, ctx, &mut inputs)?);
		}
		projections.push(Projection::Computed {
			alias,
			expression,
		});
	}
	Ok((keys, projections, slots, inputs))
}

fn percentile_call_error(failure: PercentileCallError) -> ValueError {
	match failure {
		PercentileCallError::ArgumentCount {
			function,
			actual,
		} if actual > 3 => too_many_arguments(function, ArgCount::new(3), actual),
		PercentileCallError::ArgumentCount {
			function,
			actual,
		} => RoutineError::FunctionArityMismatch {
			function,
			expected: 2,
			actual,
		}
		.into(),
		PercentileCallError::NotLiteral {
			argument,
			index,
		} => error!(operation::aggregate_argument_not_literal(argument, PERCENTILE_FUNCTION, index)),
		PercentileCallError::PercentileNotANumber {
			argument,
		} => error!(operation::aggregate_percentile_not_a_number(argument)),
		PercentileCallError::PercentileOutOfRange {
			argument,
		} => error!(operation::aggregate_percentile_out_of_range(argument)),
		PercentileCallError::Accuracy {
			argument,
			error: DigestError::AccuracyOutOfRange,
		} => error!(operation::aggregate_accuracy_out_of_range(argument)),
		PercentileCallError::Accuracy {
			argument,
			error: DigestError::AccuracyNotWholePpm,
		} => error!(operation::aggregate_accuracy_not_whole_ppm(argument)),
		PercentileCallError::Accuracy {
			argument,
			error: DigestError::AccuracyNotANumber,
		} => error!(operation::aggregate_accuracy_not_a_number(argument)),
		PercentileCallError::Accuracy {
			argument,
			error,
		} => RoutineError::FunctionExecutionFailed {
			function: argument,
			reason: error.to_string(),
		}
		.into(),
	}
}

fn aggregate_slot(
	call: &CallExpression,
	name: &Fragment,
	routines: &Routines,
	ctx: &QueryContext,
	inputs: &mut Vec<Expression>,
) -> Result<AggregateSlot, ValueError> {
	let func_name = call.func.0.text();
	let function = routines.get_aggregate_function(func_name).ok_or_else(|| RoutineError::FunctionNotFound {
		function: call.func.0.clone(),
	})?;

	let literals = literal_arguments(call, function.literal_arguments_max())?;

	let mut fn_ctx = FunctionContext {
		fragment: name.clone(),
		identity: ctx.identity,
		row_count: 0,
		runtime_context: &ctx.services.runtime_context,
		statement: &ctx.statement,
		input_types: &[],
	};

	let accumulator = parity::accumulator(function.as_ref(), &mut fn_ctx, &literals)?.ok_or_else(|| {
		RoutineError::FunctionExecutionFailed {
			function: call.func.0.clone(),
			reason: format!("Function {} is not an aggregate", func_name),
		}
	})?;

	let input = match call.args.first() {
		Some(Expression::Column(c)) => SlotInput::Column {
			name: c.0.name.text().to_string(),
			fragment: c.0.name.clone(),
		},
		Some(Expression::AccessSource(access)) => SlotInput::Column {
			name: access.column.name.text().to_string(),
			fragment: access.column.name.clone(),
		},
		Some(expression) => {
			inputs.push(expression.clone());
			SlotInput::Expression(inputs.len() - 1)
		}
		None => {
			return Err(RoutineError::FunctionArityMismatch {
				function: call.func.0.clone(),
				expected: 1,
				actual: 0,
			}
			.into());
		}
	};

	Ok(AggregateSlot {
		input,
		function,
		name: name.clone(),
		literals,
		accumulator,
		is_typed: false,
	})
}

pub(crate) fn literal_arguments(
	call: &CallExpression,
	literals_max: LiteralArguments,
) -> Result<Vec<LiteralArgument>, ValueError> {
	let func_name = call.func.0.text();
	let args_max = ArgCount::new(literals_max.count() + 1);
	if call.args.len() > args_max.count() {
		return Err(too_many_arguments(call.func.0.clone(), args_max, call.args.len()));
	}

	call.args
		.iter()
		.enumerate()
		.skip(1)
		.map(|(index, argument)| match argument {
			Expression::Constant(constant) => Ok(literal_argument(constant)),
			other => Err(error!(operation::aggregate_argument_not_literal(
				other.full_fragment_owned(),
				func_name,
				index + 1
			))),
		})
		.collect()
}

fn too_many_arguments(function: Fragment, args_max: ArgCount, actual: usize) -> ValueError {
	let noun = if args_max.count() == 1 {
		"argument"
	} else {
		"arguments"
	};
	TypeError::Function {
		kind: FunctionErrorKind::TooManyArguments {
			args_max,
			actual,
		},
		message: format!(
			"aggregate function {} takes at most {} {}, got {}",
			function.text(),
			args_max.count(),
			noun,
			actual
		),
		fragment: function,
	}
	.into()
}

fn literal_argument(constant: &ConstantExpression) -> LiteralArgument {
	let (kind, fragment) = match constant {
		ConstantExpression::None {
			fragment,
		} => (LiteralKind::None, fragment),
		ConstantExpression::Bool {
			fragment,
		} => (LiteralKind::Bool, fragment),
		ConstantExpression::Number {
			fragment,
		} => (LiteralKind::Number, fragment),
		ConstantExpression::Text {
			fragment,
		} => (LiteralKind::Text, fragment),
		ConstantExpression::Temporal {
			fragment,
		} => (LiteralKind::Temporal, fragment),
		ConstantExpression::Duration {
			fragment,
		} => (LiteralKind::Duration, fragment),
	};
	LiteralArgument {
		kind,
		fragment: fragment.clone(),
	}
}

pub(crate) fn align_values(
	dict: &GroupKeyDict,
	value_type: ValueType,
	produced: Vec<(GroupId, Value)>,
	name: &str,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let is_untyped =
		value_type == Value::none().get_type() && produced.iter().all(|(_, value)| *value == Value::none());
	let mut by_group: Vec<Option<Value>> = vec![None; dict.len()];
	for (group, value) in produced {
		if let Some(slot) = by_group.get_mut(group.index()) {
			*slot = Some(value);
		}
	}

	let aligned = by_group
		.into_iter()
		.enumerate()
		.map(|(index, value)| {
			value.ok_or_else(|| {
				CoreError::FrameError {
					message: format!(
						"Group key {:?} missing in aggregate output",
						dict.key_values(GroupId(index as u32))
					),
				}
				.into()
			})
		})
		.collect::<Result<Vec<_>, ValueError>>()?;

	if is_untyped {
		return Ok(none(name, aligned.len()));
	}
	let mut builder = ColumnBuilder::with_capacity(value_type, aligned.len());
	for value in aligned {
		builder.push_value(value);
	}
	Ok(builder.finish(name))
}
