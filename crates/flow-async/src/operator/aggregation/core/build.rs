// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::layout::RowLayout;
use reifydb_core::{
	expression::{Expression, name::display_label},
	interface::catalog::flow::OperatorId,
};
use reifydb_flow::{
	aggregate::{AggregateContext, DigestSlots, SlotArg, SlotKind, rewrite_aggregates},
	compiler::operator::aggregate_validation::aggregate_call_diagnostic,
	context::FlowContext,
	operator::{layout_context, map::layout_column},
};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::value_type::{ValueType, field::FieldType},
};

use crate::{
	operator::aggregation::{
		accumulator::RowAccumulator,
		core::{Aggregation, SlotInput, bare_slot, declared_slot_type},
	},
	window::{coord::ByDateTime, engine::tumbling::TumblingEngine},
};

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
				.collect(),
			None => Vec::new(),
		};
		let aggregate_fields = aggregate_output_names.iter().enumerate().map(|(index, name)| {
			let declared =
				bare_outputs.as_ref().and_then(|bare| slot_types.get(bare[index]).cloned().flatten());
			let value_type = match declared.map(|declared| declared.inner_type().clone()) {
				Some(inner) if inner != ValueType::Any => ValueType::Option(Box::new(inner)),
				_ => ValueType::Any,
			};
			(name.clone(), FieldType::from(value_type))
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
			let declared = output_layout.columns()[index].field_type.value_type.clone();
			all_declared &=
				declared.is_some_and(|value_type| !matches!(value_type.inner_type(), ValueType::Any));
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
			tumbling_engine: None,
			digests,
			ctx,
		})
	}

	pub(crate) fn tumbling_engine_slot(
		&mut self,
	) -> &mut Option<Box<TumblingEngine<Hash128, ByDateTime, RowAccumulator>>> {
		&mut self.tumbling_engine
	}
}
