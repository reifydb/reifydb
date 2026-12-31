// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	iter::once,
};

use reifydb_codec::row::layout::RowLayout;
use reifydb_routine_abi::{error::RoutineError, registry::Routines};
use reifydb_rql_expression::{
	Expression,
	compound::{PrefixExpression, PrefixOperator},
	constant::ConstantExpression,
	identifier::{ColumnIdentifier, ColumnObject},
	reference::{CallExpression, ColumnExpression, IdentExpression},
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		digest::{
			DigestError,
			literal::{parse_accuracy, parse_percentile},
		},
		sumtype::SumTypeId,
		value_type::{ValueType, input_types::InputTypes, type_spec::TypeSpec},
	},
};

pub const DIGEST_FUNCTION: &str = "stats::digest";
pub const PERCENTILE_FUNCTION: &str = "stats::approx_percentile";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlotKind {
	Count {
		count_star: bool,
	},
	Sum,
	Avg,
	Min,
	Max,
	First,
	Last,
	WindowStart,
	WindowEnd,
	WindowDuration,
	WindowLast,
	Digest {
		accuracy: Option<u32>,
	},
}

impl SlotKind {
	pub fn requires_span(self) -> bool {
		matches!(self, SlotKind::WindowStart | SlotKind::WindowEnd | SlotKind::WindowDuration)
	}

	pub fn requires_event_time(self) -> bool {
		matches!(self, SlotKind::WindowLast)
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggregateContext {
	Windowed,
	Grouped,
}

pub enum SlotArg {
	Star,
	Column(String),
	Expr(Expression),
	EventTime,
}

fn window_slot_kind(name: &str) -> Option<SlotKind> {
	match name {
		"window::start" => Some(SlotKind::WindowStart),
		"window::end" => Some(SlotKind::WindowEnd),
		"window::duration" => Some(SlotKind::WindowDuration),
		"window::last" => Some(SlotKind::WindowLast),
		_ => None,
	}
}

fn window_value_kind(name: &str) -> Option<SlotKind> {
	match name {
		"window::first_value" => Some(SlotKind::First),
		"window::last_value" => Some(SlotKind::Last),
		_ => None,
	}
}

fn slot_call(expr: &Expression) -> Option<&CallExpression> {
	let inner = match expr {
		Expression::Alias(alias) => alias.expression.as_ref(),
		other => other,
	};
	match inner {
		Expression::Call(call) => Some(call),
		_ => None,
	}
}

fn input_arg(input: &Expression) -> SlotArg {
	match input {
		Expression::Column(col) => SlotArg::Column(col.0.name.text().to_string()),
		other => SlotArg::Expr(other.clone()),
	}
}

fn number_literal(argument: &Expression) -> Option<String> {
	match argument {
		Expression::Constant(ConstantExpression::Number {
			fragment,
		}) => Some(fragment.text().to_string()),
		Expression::Prefix(PrefixExpression {
			operator: PrefixOperator::Minus(_),
			expression,
			..
		}) => match expression.as_ref() {
			Expression::Constant(ConstantExpression::Number {
				fragment,
			}) => Some(format!("-{}", fragment.text())),
			_ => None,
		},
		_ => None,
	}
}

fn is_literal(argument: &Expression) -> bool {
	matches!(argument, Expression::Constant(_)) || number_literal(argument).is_some()
}

fn accuracy_literal(argument: &Expression) -> Result<u32, DigestError> {
	number_literal(argument).map_or(Err(DigestError::AccuracyNotANumber), |text| parse_accuracy(&text))
}

fn digest_accuracy_error(expr: &Expression) -> Option<DigestError> {
	let call = slot_call(expr)?;
	match (call.func.0.text(), call.args.as_slice()) {
		(DIGEST_FUNCTION, [_, accuracy]) => accuracy_literal(accuracy).err(),
		_ => None,
	}
}

pub fn synthetic_aggregate_column_name(idx: usize) -> String {
	format!("__aggregate{idx}")
}

pub fn synthetic_aggregate_index(name: &str) -> Option<usize> {
	let index = name.strip_prefix("__aggregate")?.parse().ok()?;
	(synthetic_aggregate_column_name(index) == name).then_some(index)
}

pub fn synthetic_aggregate_column(idx: usize) -> Expression {
	let name = synthetic_aggregate_column_name(idx);
	Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Alias(Fragment::internal(name.clone())),
		name: Fragment::internal(name),
	}))
}

pub fn classify_slot(routines: &Routines, expr: &Expression, context: AggregateContext) -> Option<(SlotKind, SlotArg)> {
	let call = slot_call(expr)?;
	let name = call.func.0.text().to_string();
	if let Some(kind) = window_slot_kind(&name) {
		if context == AggregateContext::Grouped || !call.args.is_empty() {
			return None;
		}
		let arg = if kind.requires_event_time() {
			SlotArg::EventTime
		} else {
			SlotArg::Star
		};
		return Some((kind, arg));
	}
	if name == DIGEST_FUNCTION {
		return match call.args.as_slice() {
			[input] => Some((
				SlotKind::Digest {
					accuracy: None,
				},
				input_arg(input),
			)),
			[input, accuracy] => Some((
				SlotKind::Digest {
					accuracy: Some(accuracy_literal(accuracy).ok()?),
				},
				input_arg(input),
			)),
			_ => None,
		};
	}
	if let Some(kind) = window_value_kind(&name) {
		return match (context, call.args.as_slice()) {
			(AggregateContext::Windowed, [input]) => Some((kind, input_arg(input))),
			_ => None,
		};
	}
	routines.get_aggregate_function(&name)?;
	let short = name.rsplit("::").next().unwrap_or(&name);
	let arg = match call.args.as_slice() {
		[] => SlotArg::Star,
		[single] => input_arg(single),
		_ => return None,
	};
	let is_star = matches!(arg, SlotArg::Star);
	let kind = match short {
		"count" => SlotKind::Count {
			count_star: is_star,
		},
		"sum" if !is_star => SlotKind::Sum,
		"avg" if !is_star => SlotKind::Avg,
		"min" if !is_star => SlotKind::Min,
		"max" if !is_star => SlotKind::Max,
		_ => return None,
	};
	Some((kind, arg))
}

pub fn aggregate_inputs(
	routines: &Routines,
	aggregations: &[Expression],
	context: AggregateContext,
) -> Vec<Expression> {
	let mut inputs = Vec::new();
	let mut digests = DigestSlots::default();
	for aggregation in aggregations {
		let mut classify = |node: &Expression, _: Option<&CallExpression>| {
			classify_slot(routines, node, context)?;
			Some(slot_call(node)?.args.first().cloned())
		};
		let rewritten =
			rewrite_aggregate_calls(&mut aggregation.clone(), &mut classify, &mut inputs, &mut digests);
		if rewritten.is_err() {
			break;
		}
	}
	inputs.into_iter().flatten().collect()
}

pub fn first_enum_as_number(
	routines: &Routines,
	aggregations: &[Expression],
	context: AggregateContext,
	layout: &RowLayout,
) -> Option<(&'static str, SumTypeId)> {
	let mut slots = Vec::new();
	let mut digests = DigestSlots::default();
	for aggregation in aggregations {
		let rewritten =
			rewrite_aggregates(routines, &mut aggregation.clone(), &mut slots, &mut digests, context);
		if rewritten.is_err() {
			break;
		}
	}
	slots.iter().find_map(|(kind, arg)| {
		let function = match kind {
			SlotKind::Sum => "math::sum",
			SlotKind::Avg => "math::avg",
			SlotKind::Min => "math::min",
			SlotKind::Max => "math::max",
			_ => return None,
		};
		let SlotArg::Column(name) = arg else {
			return None;
		};
		Some((function, layout.enum_column(name)?.field_type.sumtype?))
	})
}

pub fn enum_is_not_a_number(function: Fragment, enum_name: String) -> ValueError {
	RoutineError::FunctionInvalidArgumentType {
		function,
		argument_index: 0,
		expected: InputTypes::numeric().expected_at(0).to_vec(),
		actual: TypeSpec::bare(ValueType::enum_named(enum_name)),
	}
	.into()
}

#[derive(Debug)]
pub enum PercentileCallError {
	ArgumentCount {
		function: Fragment,
		actual: usize,
	},
	NotLiteral {
		argument: Fragment,
		index: usize,
	},
	PercentileNotANumber {
		argument: Fragment,
	},
	PercentileOutOfRange {
		argument: Fragment,
	},
	Accuracy {
		argument: Fragment,
		error: DigestError,
	},
}

#[derive(Debug, Default)]
pub struct DigestSlots {
	shared: HashMap<(String, Option<u32>), usize>,
	percentile: HashSet<usize>,
}

impl DigestSlots {
	pub fn function_written(&self, slot: usize) -> &'static str {
		if self.percentile.contains(&slot) {
			PERCENTILE_FUNCTION
		} else {
			DIGEST_FUNCTION
		}
	}
}

#[derive(Debug)]
pub enum AggregateCallError {
	DigestAccuracy(DigestError),
	Percentile(PercentileCallError),
}

pub fn rewrite_aggregates(
	routines: &Routines,
	expr: &mut Expression,
	slots: &mut Vec<(SlotKind, SlotArg)>,
	digests: &mut DigestSlots,
	context: AggregateContext,
) -> Result<bool, AggregateCallError> {
	let mut accuracy = None;
	let rewritten = rewrite_aggregate_calls(
		expr,
		&mut |node, _| {
			if accuracy.is_none() {
				accuracy = digest_accuracy_error(node);
			}
			classify_slot(routines, node, context)
		},
		slots,
		digests,
	);
	if let Some(error) = accuracy {
		return Err(AggregateCallError::DigestAccuracy(error));
	}
	rewritten.map(|reads| reads.is_some()).map_err(AggregateCallError::Percentile)
}

pub fn rewrite_aggregate_calls<T>(
	expr: &mut Expression,
	classify: &mut impl FnMut(&Expression, Option<&CallExpression>) -> Option<T>,
	slots: &mut Vec<T>,
	digests: &mut DigestSlots,
) -> Result<Option<usize>, PercentileCallError> {
	if let Expression::Call(call) = expr
		&& call.func.0.text() == PERCENTILE_FUNCTION
	{
		let Some(read) = percentile_read(call, classify, slots, digests)? else {
			return Ok(None);
		};
		*expr = read;
		return Ok(Some(1));
	}
	if let Some(slot) = classify(expr, None) {
		let idx = slots.len();
		slots.push(slot);
		*expr = synthetic_aggregate_column(idx);
		return Ok(Some(1));
	}
	match expr {
		Expression::Alias(a) => rewrite_aggregate_calls(a.expression.as_mut(), classify, slots, digests),
		Expression::Cast(c) => rewrite_aggregate_calls(c.expression.as_mut(), classify, slots, digests),
		Expression::Prefix(p) => rewrite_aggregate_calls(p.expression.as_mut(), classify, slots, digests),
		Expression::Add(e) => rewrite_operands(e.left.as_mut(), e.right.as_mut(), classify, slots, digests),
		Expression::Sub(e) => rewrite_operands(e.left.as_mut(), e.right.as_mut(), classify, slots, digests),
		Expression::Mul(e) => rewrite_operands(e.left.as_mut(), e.right.as_mut(), classify, slots, digests),
		Expression::Div(e) => rewrite_operands(e.left.as_mut(), e.right.as_mut(), classify, slots, digests),
		Expression::Rem(e) => rewrite_operands(e.left.as_mut(), e.right.as_mut(), classify, slots, digests),
		Expression::Constant(_) => Ok(Some(0)),
		_ => Ok(None),
	}
}

fn rewrite_operands<T>(
	left: &mut Expression,
	right: &mut Expression,
	classify: &mut impl FnMut(&Expression, Option<&CallExpression>) -> Option<T>,
	slots: &mut Vec<T>,
	digests: &mut DigestSlots,
) -> Result<Option<usize>, PercentileCallError> {
	let left = rewrite_aggregate_calls(left, classify, slots, digests)?;
	let right = rewrite_aggregate_calls(right, classify, slots, digests)?;
	Ok(left.zip(right).map(|(left, right)| left + right))
}

fn percentile_read<T>(
	call: &CallExpression,
	classify: &mut impl FnMut(&Expression, Option<&CallExpression>) -> Option<T>,
	slots: &mut Vec<T>,
	digests: &mut DigestSlots,
) -> Result<Option<Expression>, PercentileCallError> {
	let (input, percentile, accuracy) = match call.args.as_slice() {
		[input, percentile] => (input, percentile, None),
		[input, percentile, accuracy] => (input, percentile, Some(accuracy)),
		_ => {
			return Err(PercentileCallError::ArgumentCount {
				function: call.func.0.clone(),
				actual: call.args.len(),
			});
		}
	};
	check_percentile_literal(percentile)?;
	let ppm = accuracy.map(percentile_accuracy).transpose()?;
	let key = match input {
		Expression::Column(column) => Some((column.0.name.text().to_string(), ppm)),
		_ => None,
	};
	let idx = match key.as_ref().and_then(|key| digests.shared.get(key)) {
		Some(idx) => *idx,
		None => {
			let digest = Expression::Call(CallExpression {
				func: IdentExpression(Fragment::internal(DIGEST_FUNCTION)),
				args: once(input.clone()).chain(accuracy.cloned()).collect(),
				fragment: call.fragment.clone(),
				full_fragment: call.full_fragment.clone(),
			});
			let Some(slot) = classify(&digest, Some(call)) else {
				return Ok(None);
			};
			let idx = slots.len();
			slots.push(slot);
			digests.percentile.insert(idx);
			if let Some(key) = key {
				digests.shared.insert(key, idx);
			}
			idx
		}
	};
	Ok(Some(Expression::Call(CallExpression {
		func: call.func.clone(),
		args: vec![synthetic_aggregate_column(idx), percentile.clone()],
		fragment: call.fragment.clone(),
		full_fragment: call.full_fragment.clone(),
	})))
}

fn check_percentile_literal(argument: &Expression) -> Result<(), PercentileCallError> {
	let fragment = argument.full_fragment_owned();
	let Some(text) = number_literal(argument) else {
		return Err(match argument {
			Expression::Constant(_) => PercentileCallError::PercentileNotANumber {
				argument: fragment,
			},
			_ => PercentileCallError::NotLiteral {
				argument: fragment,
				index: 2,
			},
		});
	};
	match parse_percentile(Fragment::internal(text)) {
		Ok(_) => Ok(()),
		Err(DigestError::PercentileOutOfRange) => Err(PercentileCallError::PercentileOutOfRange {
			argument: fragment,
		}),
		Err(_) => Err(PercentileCallError::PercentileNotANumber {
			argument: fragment,
		}),
	}
}

fn percentile_accuracy(argument: &Expression) -> Result<u32, PercentileCallError> {
	let fragment = argument.full_fragment_owned();
	if !is_literal(argument) {
		return Err(PercentileCallError::NotLiteral {
			argument: fragment,
			index: 3,
		});
	}
	accuracy_literal(argument).map_err(|error| PercentileCallError::Accuracy {
		argument: fragment,
		error,
	})
}

#[cfg(test)]
mod tests;
