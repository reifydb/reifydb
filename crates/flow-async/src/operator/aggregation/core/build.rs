// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow::{
	aggregate::{
		AggregateContext, DigestSlots, SlotArg, SlotKind, rewrite_aggregates, synthetic_aggregate_column_name,
	},
	compiler::operator::aggregate_validation::aggregate_call_diagnostic,
	context::FlowContext,
	operator::{layout_context, map::layout_column},
};
use reifydb_flow_window::{coord::ByDateTime, engine::tumbling::TumblingEngine};
use reifydb_model::{
	error::diagnostic::flow::aggregate::flow_extremum_input_rejected, interface::catalog::flow::OperatorId,
};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_evaluate::tree::row::RowExpr;
use reifydb_rql_expression::Expression;
use reifydb_rql_syntax::print::expression::display_label;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::value_type::{ValueType, field::FieldType},
};

use crate::operator::aggregation::{
	accumulator::RowAccumulator,
	core::{Aggregation, SlotInput, bare_slot, declared_slot_type},
};

fn keyable_extremum(input: &ValueType) -> bool {
	!matches!(
		input,
		ValueType::Any
			| ValueType::Digest { .. }
			| ValueType::List(_) | ValueType::Tuple(_)
			| ValueType::Record(_)
	)
}

impl Aggregation {
	#[allow(clippy::too_many_arguments)]
	pub fn new(
		operator: OperatorId,
		parent_layout: Option<RowLayout>,
		group_by: Vec<Expression>,
		aggregations: Vec<Expression>,
		routines: Routines,
		runtime_context: RuntimeContext,
		context: AggregateContext,
		ctx: Arc<FlowContext>,
	) -> Result<Self, ValueError> {
		let aggregate_output_names: Vec<String> =
			aggregations.iter().map(|e| display_label(e).text().to_string()).collect();

		let mut slots: Vec<(SlotKind, SlotArg)> = Vec::new();
		let mut digests = DigestSlots::default();
		let mut rewritten_outputs: Vec<Expression> = Vec::new();
		let mut all_representable = !aggregations.is_empty();
		for aggregate in &aggregations {
			let mut expr = aggregate.clone();
			let representable = rewrite_aggregates(&routines, &mut expr, &mut slots, &mut digests, context)
				.map_err(|error| {
					ValueError(Box::new(aggregate_call_diagnostic(
						display_label(aggregate).text(),
						error,
					)))
				})?;
			if representable {
				rewritten_outputs.push(expr);
			} else {
				all_representable = false;
				break;
			}
		}
		let slot_count = slots.len();
		let (slot_kinds, slot_inputs, slot_args, outputs, bare_outputs) = if all_representable {
			let mut kinds = Vec::with_capacity(slots.len());
			let mut inputs = Vec::with_capacity(slots.len());
			let mut arg_expressions = Vec::new();
			for (kind, arg) in slots {
				kinds.push(kind);
				inputs.push(match arg {
					SlotArg::Star => SlotInput::Star,
					SlotArg::Column(name) => SlotInput::Column(name),
					SlotArg::Expr(expr) => {
						let idx = arg_expressions.len();
						arg_expressions.push(expr);
						SlotInput::Expr(idx)
					}
					SlotArg::EventTime => SlotInput::EventTime,
				});
			}
			if context == AggregateContext::Grouped {
				kinds.push(SlotKind::WindowLast);
				inputs.push(SlotInput::EventTime);
			}
			let bare: Option<Vec<usize>> =
				rewritten_outputs.iter().map(|output| bare_slot(output, slot_count)).collect();
			(Some(kinds), inputs, arg_expressions, rewritten_outputs, bare)
		} else {
			(None, Vec::new(), Vec::new(), Vec::new(), None)
		};
		let statement = StatementContext {
			time: runtime_context.clock.now(),
		};
		let layout_ctx = layout_context(&routines, &runtime_context, &ctx, &statement);
		let slot_types: Vec<Option<ValueType>> = match &slot_kinds {
			Some(kinds) => kinds
				.iter()
				.zip(&slot_inputs)
				.map(|(kind, input)| {
					declared_slot_type(
						*kind,
						input,
						parent_layout.as_ref(),
						&slot_args,
						&layout_ctx,
					)
				})
				.collect::<Result<_, ValueError>>()?,
			None => Vec::new(),
		};
		if let Some(kinds) = &slot_kinds {
			for (kind, input) in kinds.iter().zip(&slot_types) {
				let function = match kind {
					SlotKind::Min => "min",
					SlotKind::Max => "max",
					_ => continue,
				};
				if let Some(input) = input
					&& !keyable_extremum(input)
				{
					return Err(ValueError(Box::new(flow_extremum_input_rejected(
						function,
						input.clone(),
					))));
				}
			}
		}
		let output_types = match (&slot_kinds, slot_types.iter().cloned().collect::<Option<Vec<_>>>()) {
			(Some(_), Some(types)) => {
				let slot_layout =
					RowLayout::overlay(types.into_iter().enumerate().map(|(slot, value_type)| {
						(
							synthetic_aggregate_column_name(slot),
							FieldType {
								value_type,
								optional: true,
								bytes_max: None,
								dictionary_id: None,
								sumtype: None,
								none_only: false,
							},
						)
					}))?;
				Some(outputs
					.iter()
					.map(|output| {
						Ok(RowExpr::bind(output, &slot_layout, &layout_ctx)?
							.field_type()?
							.value_type)
					})
					.collect::<Result<Vec<_>, ValueError>>()?)
			}
			_ => None,
		};
		let aggregate_fields = aggregate_output_names.iter().enumerate().map(|(index, name)| {
			let declared = match &output_types {
				Some(types) => types.get(index).cloned(),
				None => bare_outputs
					.as_ref()
					.and_then(|bare| slot_types.get(bare[index]).cloned().flatten()),
			};
			let field_type = match declared {
				Some(value_type) if value_type != ValueType::Any => FieldType {
					value_type,
					optional: true,
					bytes_max: None,
					dictionary_id: None,
					sumtype: None,
					none_only: false,
				},
				_ => FieldType::optional_any(),
			};
			(name.clone(), field_type)
		});
		let mut output_columns = group_by
			.iter()
			.map(|e| layout_column(parent_layout.as_ref(), parent_layout.as_ref(), e, &layout_ctx))
			.collect::<Result<Vec<_>, ValueError>>()?;
		output_columns.extend(aggregate_fields);
		let output_layout = RowLayout::overlay(output_columns)?;
		let group_names: Vec<String> =
			(0..group_by.len()).map(|index| output_layout.columns()[index].name.clone()).collect();
		let mut all_declared = slot_kinds.is_some() && slot_types.iter().all(Option::is_some);
		for index in 0..group_names.len() {
			all_declared &= output_layout.columns()[index].field_type.value_type != ValueType::Any;
		}

		Ok(Self {
			operator,
			output_layout,
			group_by,
			group_names,
			aggregate_output_names,
			slot_kinds,
			slot_inputs,
			slot_args,
			outputs,
			bare_outputs,
			slot_types,
			all_declared,
			routines,
			runtime_context,
			statement,
			tumbling_engines: Vec::new(),
			digests,
			ctx,
		})
	}

	pub(crate) fn tumbling_engines(
		&mut self,
	) -> &mut Vec<Box<TumblingEngine<Hash128, ByDateTime, RowAccumulator>>> {
		&mut self.tumbling_engines
	}
}
