// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow::{
	aggregate::{AggregateContext, aggregate_inputs, enum_is_not_a_number, first_enum_as_number},
	context::FlowContext,
	error::FlowGraphError,
	operator::{
		append::AppendOperator, check_conditions, check_expressions, extend::ExtendOperator,
		filter::FilterOperator, first_input, layout_context, map::MapOperator, parameters::check_parameters,
		sort::SortOperator, source::expand_enum_groups,
	},
};
use reifydb_model::{
	flow::dag::FlowDag,
	interface::catalog::flow::{FlowId, OperatorId},
	operator_with::{AggregateWith, ApplyWith, ChangesWith, DistinctWith, WindowWith, Windows},
	sort::SortKey,
};
use reifydb_rql_expression::Expression;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{config::ExtensionParams, error::ValueError, fragment::Fragment};

use crate::{
	engine::{FlowEngineInner, register::config::evaluate_operator_params},
	operator::{
		aggregation::operator::AggregateOperator,
		apply::{ApplyOperator, output_layout_of, without_omitted_dictionaries},
		changes::ChangesOperator,
		distinct::operator::DistinctOperator,
		gate::GateOperator,
		take::TakeOperator,
		window::{
			member::MemberWindowConfig,
			operator::{WindowConfig, WindowOperator},
		},
	},
};

mod join;

impl FlowEngineInner {
	#[inline]
	pub(crate) fn add_filter(
		&mut self,
		txn: &mut Transaction<'_>,
		flow_id: FlowId,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		conditions: Vec<Expression>,
		ctx: &Arc<FlowContext>,
	) -> Result<(), ValueError> {
		let input = first_input(inputs)?;
		let parent_layout = self.parent_layout(flow_id, input)?;
		let typing = self.decoded_parent_layout(txn, flow_id, input)?;
		let statement = StatementContext {
			time: self.runtime_context.clock.now(),
		};
		let typing_ctx = layout_context(&self.routines, &self.runtime_context, ctx, &statement);
		check_conditions(typing.as_ref(), &conditions, &typing_ctx)?;
		self.operators.insert(
			(flow_id, operator_id),
			Box::new(FilterOperator::new(
				parent_layout,
				operator_id,
				conditions,
				self.routines.clone(),
				self.runtime_context.clone(),
				Arc::clone(ctx),
			)?),
		);
		Ok(())
	}

	#[inline]
	pub(crate) fn add_gate(
		&mut self,
		txn: &mut Transaction<'_>,
		flow_id: FlowId,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		conditions: Vec<Expression>,
		ctx: &Arc<FlowContext>,
	) -> Result<(), ValueError> {
		let input = first_input(inputs)?;
		let parent_layout = self.decoded_parent_layout(txn, flow_id, input)?;
		let input_layout = self.parent_layout(flow_id, input)?;
		let statement = StatementContext {
			time: self.runtime_context.clock.now(),
		};
		let typing_ctx = layout_context(&self.routines, &self.runtime_context, ctx, &statement);
		check_conditions(parent_layout.as_ref(), &conditions, &typing_ctx)?;
		self.operators.insert(
			(flow_id, operator_id),
			Box::new(
				GateOperator::new(
					parent_layout,
					operator_id,
					conditions,
					self.routines.clone(),
					self.runtime_context.clone(),
					Arc::clone(ctx),
				)?
				.with_input_layout(input_layout),
			),
		);
		Ok(())
	}

	#[inline]
	pub(crate) fn add_changes(
		&mut self,
		flow_id: FlowId,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		with: ChangesWith,
	) -> Result<(), ValueError> {
		let parent_layout = self.parent_layout(flow_id, first_input(inputs)?)?;
		let operator = ChangesOperator::new(operator_id, parent_layout, with);
		operator.check_names()?;
		self.operators.insert((flow_id, operator_id), Box::new(operator));
		Ok(())
	}

	#[inline]
	pub(crate) fn add_map(
		&mut self,
		txn: &mut Transaction<'_>,
		flow_id: FlowId,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		expressions: Vec<Expression>,
		ctx: &Arc<FlowContext>,
	) -> Result<(), ValueError> {
		let input = first_input(inputs)?;
		let parent = self.parent_layout(flow_id, input)?;
		let input_system = parent.as_ref().map(RowLayout::system_columns).unwrap_or_default();
		let input_layout = parent.clone();
		let parent_layout = parent.map(|layout| layout.user_layout()).transpose()?;
		let decoded_layout = self
			.decoded_parent_layout(txn, flow_id, input)?
			.map(|layout| layout.user_layout())
			.transpose()?;
		let expressions = expand_enum_groups(parent_layout.as_ref(), expressions, |id| {
			self.catalog.get_sumtype(&mut txn.reborrow(), id)
		})?;
		self.operators.insert(
			(flow_id, operator_id),
			Box::new(
				MapOperator::new(
					parent_layout,
					operator_id,
					expressions,
					self.routines.clone(),
					self.runtime_context.clone(),
					Arc::clone(ctx),
				)?
				.with_decoded_layout(decoded_layout)
				.with_input_system(input_system)
				.with_input_layout(input_layout),
			),
		);
		Ok(())
	}

	#[inline]
	pub(crate) fn add_extend(
		&mut self,
		txn: &mut Transaction<'_>,
		flow_id: FlowId,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		expressions: Vec<Expression>,
		ctx: &Arc<FlowContext>,
	) -> Result<(), ValueError> {
		let input = first_input(inputs)?;
		let parent = self.parent_layout(flow_id, input)?;
		let input_system = parent.as_ref().map(RowLayout::system_columns).unwrap_or_default();
		let input_layout = parent.clone();
		let parent_layout = parent.map(|layout| layout.user_layout()).transpose()?;
		let decoded_layout = self
			.decoded_parent_layout(txn, flow_id, input)?
			.map(|layout| layout.user_layout())
			.transpose()?;
		let expressions = expand_enum_groups(parent_layout.as_ref(), expressions, |id| {
			self.catalog.get_sumtype(&mut txn.reborrow(), id)
		})?;
		let operator = ExtendOperator::new(
			parent_layout,
			operator_id,
			expressions,
			self.routines.clone(),
			self.runtime_context.clone(),
			Arc::clone(ctx),
		)?
		.with_decoded_layout(decoded_layout)
		.with_input_system(input_system)
		.with_input_layout(input_layout);
		operator.check_names()?;
		self.operators.insert((flow_id, operator_id), Box::new(operator));
		Ok(())
	}

	#[inline]
	pub(crate) fn add_sort(
		&mut self,
		flow_id: FlowId,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		by: Vec<SortKey>,
	) -> Result<(), ValueError> {
		let parent_layout = self.parent_layout(flow_id, first_input(inputs)?)?;
		let operator = SortOperator::new(parent_layout, operator_id).with_keys(by);
		operator.check_names()?;
		self.operators.insert((flow_id, operator_id), Box::new(operator));
		Ok(())
	}

	#[inline]
	pub(crate) fn add_take(
		&mut self,
		txn: &mut Transaction<'_>,
		flow_id: FlowId,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		limit: usize,
	) -> Result<(), ValueError> {
		let input = first_input(inputs)?;
		let parent_layout = self.decoded_parent_layout(txn, flow_id, input)?;
		let input_layout = self.parent_layout(flow_id, input)?;
		self.operators.insert(
			(flow_id, operator_id),
			Box::new(TakeOperator::new(parent_layout, operator_id, limit).with_input_layout(input_layout)),
		);
		Ok(())
	}

	#[inline]
	pub(crate) fn add_distinct(
		&mut self,
		txn: &mut Transaction<'_>,
		flow_id: FlowId,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		expressions: Vec<Expression>,
		_with: DistinctWith,
		ctx: &Arc<FlowContext>,
	) -> Result<(), ValueError> {
		let input = first_input(inputs)?;
		let parent_layout = self.decoded_parent_layout(txn, flow_id, input)?;
		let input_layout = self.parent_layout(flow_id, input)?;
		let parent_user_layout = parent_layout.as_ref().map(RowLayout::user_layout).transpose()?;
		let expressions = expand_enum_groups(parent_user_layout.as_ref(), expressions, |id| {
			self.catalog.get_sumtype(&mut txn.reborrow(), id)
		})?;
		let statement = StatementContext {
			time: self.runtime_context.clock.now(),
		};
		let typing_ctx = layout_context(&self.routines, &self.runtime_context, ctx, &statement);
		check_expressions(parent_layout.as_ref(), &expressions, &typing_ctx)?;
		self.operators.insert(
			(flow_id, operator_id),
			Box::new(
				DistinctOperator::new(
					parent_layout,
					operator_id,
					expressions,
					self.routines.clone(),
					self.runtime_context.clone(),
					Arc::clone(ctx),
				)?
				.with_input_layout(input_layout),
			),
		);
		Ok(())
	}

	#[inline]
	pub(crate) fn add_append(
		&mut self,
		flow: &FlowDag,
		flow_id: FlowId,
		operator_id: OperatorId,
		inputs: &[OperatorId],
	) -> Result<(), ValueError> {
		let mut parent_layouts = Vec::with_capacity(inputs.len());

		for input_node_id in inputs {
			let layout = self
				.operators
				.get(&(flow_id, *input_node_id))
				.ok_or_else(|| {
					ValueError::from(FlowGraphError::ParentOperatorNotFound {
						input: format!("{:?}", input_node_id),
					})
				})?
				.output_layout()?;
			parent_layouts.push(layout);
		}

		self.operators.insert(
			(flow_id, operator_id),
			Box::new(AppendOperator::from_flow(flow, operator_id, inputs, parent_layouts)?),
		);
		Ok(())
	}

	#[inline]
	pub(crate) fn add_apply(
		&mut self,
		flow_id: FlowId,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		operator: String,
		params: Vec<Expression>,
		with: ApplyWith,
	) -> Result<(), ValueError> {
		let values = evaluate_operator_params(params.as_slice(), &self.routines, &self.runtime_context)?;
		let input_layout = self.parent_layout(flow_id, first_input(inputs)?)?;
		let parent_layout = input_layout.as_ref().map(RowLayout::user_layout).transpose()?;

		let provider = self.operator_provider.clone();
		let values = match provider.parameters(&operator) {
			Some(declared) => check_parameters(&operator, declared, values, parent_layout.as_ref())?,
			None => values,
		};
		let params = ExtensionParams::new(operator.as_str(), values);
		let inner = provider.provide(operator_id, &params, &with)?;
		let layout = output_layout_of(
			parent_layout,
			inner.output_layout()?.map(|layout| layout.user_layout()).transpose()?,
			&inner.output_dictionaries(),
		)?;
		let layout = without_omitted_dictionaries(layout, &inner.omitted_dictionaries())?;

		self.operators.insert(
			(flow_id, operator_id),
			Box::new(
				ApplyOperator::new(layout, operator_id, inner, &with)?
					.with_input_layout(input_layout)
					.with_bound_layouts()?,
			),
		);
		Ok(())
	}

	#[inline]
	#[allow(clippy::too_many_arguments)]
	pub(crate) fn add_window(
		&mut self,
		txn: &mut Transaction<'_>,
		flow_id: FlowId,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		group_by: Vec<Expression>,
		aggregations: Vec<Expression>,
		with: WindowWith,
		ctx: &Arc<FlowContext>,
	) -> Result<(), ValueError> {
		let input = first_input(inputs)?;
		let input_layout = self.parent_layout(flow_id, input)?;
		let parent_layout = self.decoded_parent_layout(txn, flow_id, input)?;
		self.check_aggregate_inputs(parent_layout.as_ref(), &aggregations, AggregateContext::Windowed, ctx)?;
		let parent_layout = parent_layout.map(|layout| layout.user_layout()).transpose()?;
		let group_by = expand_enum_groups(parent_layout.as_ref(), group_by, |id| {
			self.catalog.get_sumtype(&mut txn.reborrow(), id)
		})?;
		self.refuse_enum_as_number(txn, parent_layout.as_ref(), &aggregations, AggregateContext::Windowed)?;
		let operator = match with.windows {
			Windows::Members(members) => WindowOperator::merged(MemberWindowConfig {
				parent_layout,
				operator: operator_id,
				members,
				group_by,
				aggregations,
				runtime_context: self.runtime_context.clone(),
				routines: self.routines.clone(),
				drop: with.drop,
				ctx: Arc::clone(ctx),
			})?,
			_ => {
				let (kind, immutable) = with.window()?;
				WindowOperator::new(WindowConfig {
					parent_layout,
					operator: operator_id,
					kind: kind.clone(),
					group_by,
					aggregations,
					runtime_context: self.runtime_context.clone(),
					routines: self.routines.clone(),
					drop: with.drop,
					immutable,
					ctx: Arc::clone(ctx),
				})?
			}
		}
		.with_input_layout(input_layout);
		self.operators.insert((flow_id, operator_id), Box::new(operator));
		Ok(())
	}

	#[inline]
	#[allow(clippy::too_many_arguments)]
	pub(crate) fn add_aggregate(
		&mut self,
		txn: &mut Transaction<'_>,
		flow_id: FlowId,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		by: Vec<Expression>,
		map: Vec<Expression>,
		_with: AggregateWith,
		ctx: &Arc<FlowContext>,
	) -> Result<(), ValueError> {
		let input = first_input(inputs)?;
		let input_layout = self.parent_layout(flow_id, input)?;
		let parent_layout = self.decoded_parent_layout(txn, flow_id, input)?;
		self.check_aggregate_inputs(parent_layout.as_ref(), &map, AggregateContext::Grouped, ctx)?;
		let parent_layout = parent_layout.map(|layout| layout.user_layout()).transpose()?;
		let by = expand_enum_groups(parent_layout.as_ref(), by, |id| {
			self.catalog.get_sumtype(&mut txn.reborrow(), id)
		})?;
		self.refuse_enum_as_number(txn, parent_layout.as_ref(), &map, AggregateContext::Grouped)?;
		let operator = AggregateOperator::new(
			parent_layout,
			operator_id,
			by,
			map,
			self.routines.clone(),
			self.runtime_context.clone(),
		)?
		.with_input_layout(input_layout);
		self.operators.insert((flow_id, operator_id), Box::new(operator));
		Ok(())
	}

	fn check_aggregate_inputs(
		&self,
		layout: Option<&RowLayout>,
		aggregations: &[Expression],
		context: AggregateContext,
		ctx: &FlowContext,
	) -> Result<(), ValueError> {
		let statement = StatementContext {
			time: self.runtime_context.clock.now(),
		};
		let typing_ctx = layout_context(&self.routines, &self.runtime_context, ctx, &statement);
		check_expressions(layout, &aggregate_inputs(&self.routines, aggregations, context), &typing_ctx)
	}

	fn refuse_enum_as_number(
		&self,
		txn: &mut Transaction<'_>,
		layout: Option<&RowLayout>,
		aggregations: &[Expression],
		context: AggregateContext,
	) -> Result<(), ValueError> {
		let Some(layout) = layout else {
			return Ok(());
		};
		match first_enum_as_number(&self.routines, aggregations, context, layout) {
			Some((function, id)) => {
				let enum_name = self.catalog.enum_name(&mut txn.reborrow(), id)?;
				Err(enum_is_not_a_number(Fragment::internal(function), enum_name))
			}
			None => Ok(()),
		}
	}
}
