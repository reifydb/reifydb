// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	expression::Expression,
	flow::dag::FlowDag,
	interface::catalog::flow::{FlowId, OperatorId},
	operator_with::{AggregateWith, ApplyWith, ChangesWith, DistinctWith, WindowWith},
};
use reifydb_flow::{
	context::FlowContext,
	error::FlowGraphError,
	operator::{
		append::AppendOperator, extend::ExtendOperator, filter::FilterOperator, first_input, map::MapOperator,
		sort::SortOperator, source::expand_enum_groups,
	},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{config::ExtensionParams, error::ValueError};

use crate::{
	engine::{FlowEngineInner, register::config::evaluate_operator_params},
	operator::{
		aggregation::operator::AggregateOperator,
		apply::{ApplyOperator, output_schema_of},
		changes::ChangesOperator,
		distinct::operator::DistinctOperator,
		gate::GateOperator,
		take::TakeOperator,
		window::operator::{WindowConfig, WindowOperator},
	},
};

mod join;

impl FlowEngineInner {
	#[inline]
	pub(crate) fn add_filter(
		&mut self,
		flow_id: FlowId,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		conditions: Vec<Expression>,
		ctx: &Arc<FlowContext>,
	) -> Result<(), ValueError> {
		let parent_schema = self.parent_schema(flow_id, first_input(inputs)?)?;
		self.operators.insert(
			(flow_id, operator_id),
			Box::new(FilterOperator::new(
				parent_schema,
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
		let parent_schema = self.decoded_parent_schema(txn, flow_id, first_input(inputs)?)?;
		self.operators.insert(
			(flow_id, operator_id),
			Box::new(GateOperator::new(
				parent_schema,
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
	pub(crate) fn add_changes(
		&mut self,
		flow_id: FlowId,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		with: ChangesWith,
	) -> Result<(), ValueError> {
		let parent_schema = self.parent_schema(flow_id, first_input(inputs)?)?;
		self.operators.insert(
			(flow_id, operator_id),
			Box::new(ChangesOperator::new(operator_id, parent_schema, with)),
		);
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
		let parent_schema = self.parent_schema(flow_id, input)?;
		let decoded_schema = self.decoded_parent_schema(txn, flow_id, input)?;
		let expressions = expand_enum_groups(parent_schema.as_ref(), expressions, |id| {
			self.catalog.get_sumtype(&mut txn.reborrow(), id)
		})?;
		self.operators.insert(
			(flow_id, operator_id),
			Box::new(
				MapOperator::new(
					parent_schema,
					operator_id,
					expressions,
					self.routines.clone(),
					self.runtime_context.clone(),
					Arc::clone(ctx),
				)?
				.with_decoded_schema(decoded_schema),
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
		let parent_schema = self.parent_schema(flow_id, input)?;
		let decoded_schema = self.decoded_parent_schema(txn, flow_id, input)?;
		let expressions = expand_enum_groups(parent_schema.as_ref(), expressions, |id| {
			self.catalog.get_sumtype(&mut txn.reborrow(), id)
		})?;
		self.operators.insert(
			(flow_id, operator_id),
			Box::new(
				ExtendOperator::new(
					parent_schema,
					operator_id,
					expressions,
					self.routines.clone(),
					self.runtime_context.clone(),
					Arc::clone(ctx),
				)?
				.with_decoded_schema(decoded_schema),
			),
		);
		Ok(())
	}

	#[inline]
	pub(crate) fn add_sort(
		&mut self,
		flow_id: FlowId,
		operator_id: OperatorId,
		inputs: &[OperatorId],
	) -> Result<(), ValueError> {
		let parent_schema = self.parent_schema(flow_id, first_input(inputs)?)?;
		self.operators.insert((flow_id, operator_id), Box::new(SortOperator::new(parent_schema, operator_id)));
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
		let parent_schema = self.decoded_parent_schema(txn, flow_id, first_input(inputs)?)?;
		self.operators
			.insert((flow_id, operator_id), Box::new(TakeOperator::new(parent_schema, operator_id, limit)));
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
		let parent_schema = self.decoded_parent_schema(txn, flow_id, first_input(inputs)?)?;
		let expressions = expand_enum_groups(parent_schema.as_ref(), expressions, |id| {
			self.catalog.get_sumtype(&mut txn.reborrow(), id)
		})?;
		self.operators.insert(
			(flow_id, operator_id),
			Box::new(DistinctOperator::new(
				parent_schema,
				operator_id,
				expressions,
				self.routines.clone(),
				self.runtime_context.clone(),
				Arc::clone(ctx),
			)?),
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
		let mut parent_schemas = Vec::with_capacity(inputs.len());

		for input_node_id in inputs {
			let schema = self
				.operators
				.get(&(flow_id, *input_node_id))
				.ok_or_else(|| {
					ValueError::from(FlowGraphError::ParentOperatorNotFound {
						input: format!("{:?}", input_node_id),
					})
				})?
				.output_schema();
			parent_schemas.push(schema);
		}

		self.operators.insert(
			(flow_id, operator_id),
			Box::new(AppendOperator::from_flow(flow, operator_id, inputs, parent_schemas)?),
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
		let params = ExtensionParams::new(operator.as_str(), values);
		let parent_schema = self.parent_schema(flow_id, first_input(inputs)?)?;

		let provider = self.operator_provider.clone();
		let inner = provider.provide(operator_id, &params, &with)?;
		let schema = output_schema_of(parent_schema, inner.output_schema())?;

		self.operators.insert(
			(flow_id, operator_id),
			Box::new(ApplyOperator::new(schema, operator_id, inner, &with)?),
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
		let parent_schema = self.decoded_parent_schema(txn, flow_id, first_input(inputs)?)?;
		let group_by = expand_enum_groups(parent_schema.as_ref(), group_by, |id| {
			self.catalog.get_sumtype(&mut txn.reborrow(), id)
		})?;
		let operator = WindowOperator::new(WindowConfig {
			parent_schema,
			operator: operator_id,
			kind: with.kind,
			group_by,
			aggregations,
			runtime_context: self.runtime_context.clone(),
			routines: self.routines.clone(),
			drop: with.drop,
			immutable: with.immutable,
			ctx: Arc::clone(ctx),
		})?;
		self.operators.insert((flow_id, operator_id), Box::new(operator));
		Ok(())
	}

	#[inline]
	pub(crate) fn add_aggregate(
		&mut self,
		txn: &mut Transaction<'_>,
		flow_id: FlowId,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		by: Vec<Expression>,
		map: Vec<Expression>,
		_with: AggregateWith,
	) -> Result<(), ValueError> {
		let parent_schema = self.decoded_parent_schema(txn, flow_id, first_input(inputs)?)?;
		let by = expand_enum_groups(parent_schema.as_ref(), by, |id| {
			self.catalog.get_sumtype(&mut txn.reborrow(), id)
		})?;
		let operator = AggregateOperator::new(
			parent_schema,
			operator_id,
			by,
			map,
			self.routines.clone(),
			self.runtime_context.clone(),
		)?;
		self.operators.insert((flow_id, operator_id), Box::new(operator));
		Ok(())
	}
}
