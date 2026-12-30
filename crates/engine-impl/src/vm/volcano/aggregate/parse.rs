// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_flow::aggregate::{DigestSlots, PERCENTILE_FUNCTION, PercentileCallError, rewrite_aggregate_calls};
use reifydb_model::error::diagnostic::operation;
use reifydb_routine_abi::{
	Function, LiteralArgument, LiteralKind, context::FunctionContext, error::RoutineError,
	literal_arguments::LiteralArguments, registry::Routines,
};
use reifydb_rql_expression::{Expression, constant::ConstantExpression, reference::CallExpression};
use reifydb_rql_syntax::print::expression::display_label;
use reifydb_value::{
	error,
	error::{FunctionErrorKind, TypeError, ValueError},
	fragment::Fragment,
	value::{constraint::arg_count::ArgCount, digest::DigestError},
};

use crate::vm::volcano::{
	aggregate::{AggregateSlot, Projection, SlotCall, SlotInput},
	query::QueryContext,
};

const PERCENTILE_ARGS_MAX: ArgCount = ArgCount::new(3);

type ParsedKeysAndAggregates = (Vec<String>, Vec<Projection>, Vec<AggregateSlot>, Vec<Expression>);

pub(crate) fn parse_keys_and_aggregates(
	by: &[Expression],
	project: &[Expression],
	routines: &Routines,
	ctx: &QueryContext,
) -> Result<ParsedKeysAndAggregates, ValueError> {
	let (keys, projections) = parse_group_keys(by)?;
	let mut parser = AggregateParser::new(projections, routines, ctx);
	for expression in project {
		parser.parse_projection(expression)?;
	}
	Ok((keys, parser.projections, parser.slots, parser.resolver.inputs))
}

struct AggregateParser<'a> {
	projections: Vec<Projection>,
	calls: Vec<SlotCall>,
	digests: DigestSlots,
	slots: Vec<AggregateSlot>,
	resolver: SlotResolver<'a>,
}

struct SlotResolver<'a> {
	routines: &'a Routines,
	context: &'a QueryContext,
	inputs: Vec<Expression>,
}

impl<'a> AggregateParser<'a> {
	fn new(projections: Vec<Projection>, routines: &'a Routines, context: &'a QueryContext) -> Self {
		Self {
			projections,
			calls: Vec::new(),
			digests: DigestSlots::default(),
			slots: Vec::new(),
			resolver: SlotResolver {
				routines,
				context,
				inputs: Vec::new(),
			},
		}
	}

	fn parse_projection(&mut self, projected: &Expression) -> Result<(), ValueError> {
		let (written, alias) = split_alias(projected);
		let expression = self.rewrite_calls(written)?;
		self.add_slots()?;
		let projection = Projection::Computed {
			alias,
			expression,
		};
		self.projections.push(projection);
		Ok(())
	}

	fn rewrite_calls(&mut self, written: &Expression) -> Result<Expression, ValueError> {
		let mut expression = written.clone();
		let reads = rewrite_aggregate_calls(
			&mut expression,
			&mut |node, origin| match node {
				Expression::Call(call) => Some(SlotCall {
					call: call.clone(),
					name: origin.unwrap_or(call).func.0.clone(),
				}),
				_ => None,
			},
			&mut self.calls,
			&mut self.digests,
		)
		.map_err(percentile_call_error)?;
		if reads.is_none_or(|reads| reads == 0) {
			return Err(error!(operation::aggregate_map_without_aggregate(written.full_fragment_owned())));
		}
		Ok(expression)
	}

	fn add_slots(&mut self) -> Result<(), ValueError> {
		for slot_call in &self.calls[self.slots.len()..] {
			self.slots.push(self.resolver.resolve_slot(slot_call)?);
		}
		Ok(())
	}
}

fn parse_group_keys(by: &[Expression]) -> Result<(Vec<String>, Vec<Projection>), ValueError> {
	let mut keys = Vec::new();
	let mut projections = Vec::new();
	for expression in by {
		let read = match expression {
			Expression::Column(column) => column.column(),
			Expression::AccessSource(access) => &access.column,
			other => {
				return Err(error!(operation::aggregate_group_by_not_column(
					other.full_fragment_owned()
				)));
			}
		};
		keys.push(read.name.text().to_string());
		projections.push(Projection::Group {
			column: read.name.text().to_string(),
			alias: read.label(),
		});
	}
	Ok((keys, projections))
}

fn split_alias(projected: &Expression) -> (&Expression, Fragment) {
	match projected {
		Expression::Alias(aliased) => (aliased.expression.as_ref(), aliased.alias.0.clone()),
		other => (other, display_label(other)),
	}
}

fn percentile_call_error(failure: PercentileCallError) -> ValueError {
	match failure {
		PercentileCallError::ArgumentCount {
			function,
			actual,
		} if actual > PERCENTILE_ARGS_MAX.count() => too_many_arguments(function, PERCENTILE_ARGS_MAX, actual),
		PercentileCallError::ArgumentCount {
			function,
			actual,
		} => too_few_arguments(function, actual),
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
			error,
		} => accuracy_error(argument, error),
	}
}

fn too_few_arguments(function: Fragment, actual: usize) -> ValueError {
	RoutineError::FunctionArityMismatch {
		function,
		expected: 2,
		actual,
	}
	.into()
}

fn accuracy_error(argument: Fragment, error: DigestError) -> ValueError {
	match error {
		DigestError::AccuracyOutOfRange => error!(operation::aggregate_accuracy_out_of_range(argument)),
		DigestError::AccuracyNotWholePpm => error!(operation::aggregate_accuracy_not_whole_ppm(argument)),
		DigestError::AccuracyNotANumber => error!(operation::aggregate_accuracy_not_a_number(argument)),
		other => RoutineError::FunctionExecutionFailed {
			function: argument,
			reason: other.to_string(),
		}
		.into(),
	}
}

impl SlotResolver<'_> {
	fn resolve_slot(&mut self, slot_call: &SlotCall) -> Result<AggregateSlot, ValueError> {
		let call = &slot_call.call;
		let function = self.resolve_function(call)?;
		let literals_max = function.literal_arguments_max();
		let literals = literal_arguments(call, literals_max)?;
		self.require_aggregate(&function, slot_call, &literals)?;
		let input = self.resolve_input(call)?;
		let name = slot_call.name.clone();
		let slot = AggregateSlot {
			input,
			function,
			name,
			literals,
		};
		Ok(slot)
	}

	fn resolve_function(&self, call: &CallExpression) -> Result<Arc<dyn Function>, ValueError> {
		let function = self.routines.get_aggregate_function(call.func.0.text()).ok_or_else(|| {
			RoutineError::FunctionNotFound {
				function: call.func.0.clone(),
			}
		})?;
		Ok(function)
	}

	fn require_aggregate(
		&self,
		function: &Arc<dyn Function>,
		slot_call: &SlotCall,
		literals: &[LiteralArgument],
	) -> Result<(), ValueError> {
		let mut function_context = FunctionContext {
			fragment: slot_call.name.clone(),
			identity: self.context.identity,
			runtime_context: &self.context.services.runtime_context,
			statement: &self.context.statement,
			input_types: &[],
		};
		let called = &slot_call.call.func.0;
		function.accumulator(&mut function_context, literals)?.ok_or_else(|| {
			RoutineError::FunctionExecutionFailed {
				function: called.clone(),
				reason: format!("Function {} is not an aggregate", called.text()),
			}
		})?;
		Ok(())
	}

	fn resolve_input(&mut self, call: &CallExpression) -> Result<SlotInput, ValueError> {
		let input = match call.args.first() {
			Some(Expression::Column(column)) => SlotInput::Column {
				name: column.0.name.text().to_string(),
				fragment: column.0.name.clone(),
			},
			Some(Expression::AccessSource(access)) => SlotInput::Column {
				name: access.column.name.text().to_string(),
				fragment: access.column.name.clone(),
			},
			Some(expression) => {
				self.inputs.push(expression.clone());
				SlotInput::Expression(self.inputs.len() - 1)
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
		Ok(input)
	}
}

pub(crate) fn literal_arguments(
	call: &CallExpression,
	literals_max: LiteralArguments,
) -> Result<Vec<LiteralArgument>, ValueError> {
	let args_max = count_args_max(literals_max);
	if has_more_args_than(call, args_max) {
		return refuse_argument_count(call, args_max);
	}
	list_literals(call)
}

fn count_args_max(literals_max: LiteralArguments) -> ArgCount {
	ArgCount::new(literals_max.count() + 1)
}

fn has_more_args_than(call: &CallExpression, args_max: ArgCount) -> bool {
	call.args.len() > args_max.count()
}

fn refuse_argument_count(call: &CallExpression, args_max: ArgCount) -> Result<Vec<LiteralArgument>, ValueError> {
	let function = call.func.0.clone();
	let actual = call.args.len();
	let error = too_many_arguments(function, args_max, actual);
	Err(error)
}

fn list_literals(call: &CallExpression) -> Result<Vec<LiteralArgument>, ValueError> {
	call.args
		.iter()
		.enumerate()
		.skip(1)
		.map(|(index, argument)| match argument {
			Expression::Constant(constant) => Ok(constant),
			other => Err(error!(operation::aggregate_argument_not_literal(
				other.full_fragment_owned(),
				call.func.0.text(),
				index + 1
			))),
		})
		.map(|constant| constant.map(literal_argument))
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
