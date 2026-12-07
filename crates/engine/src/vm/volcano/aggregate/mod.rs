// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod parse;

use std::{mem, sync::Arc};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_core::{
	error::diagnostic::{operation, query},
	expression::{Expression, reference::CallExpression},
	metrics::heap::HeapSize,
	value::{
		batch::{batch, group::group_by, mark_field},
		column::{
			factory::rename,
			headers::ColumnHeaders,
			view::group_by::{GroupId, GroupKeyDict, GroupRows},
		},
	},
};
use reifydb_evaluate::tree::ResolvedExpr;
use reifydb_flow::aggregate::synthetic_aggregate_column_name;
use reifydb_routine_abi::{
	Accumulator, Function, LiteralArgument, broadcast::row_of, context::FunctionContext, error::RoutineError,
	parity,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	reifydb_assertions,
	value::{
		column_view::ColumnView,
		system_columns::sumtype_tag_index,
		value_type::{
			ValueType,
			field::{FieldType, from_field},
		},
	},
};
use tracing::instrument;

use super::NoopNode;
use crate::vm::volcano::{
	aggregate::parse::{align_values, parse_keys_and_aggregates},
	query::{QueryContext, QueryNode, charge_query_memory_bytes, eval_context_from_query},
	udf::UdfEvalNode,
};

enum SlotInput {
	Column {
		name: String,
		fragment: Fragment,
	},
	Expression(usize),
}

pub(crate) struct AggregateSlot {
	input: SlotInput,
	function: Arc<dyn Function>,
	name: Fragment,
	literals: Vec<LiteralArgument>,
	accumulator: Box<dyn Accumulator>,
	is_typed: bool,
}

impl AggregateSlot {
	fn update(
		&mut self,
		columns: &RecordBatch,
		inputs: &[(FieldRef, ArrayRef)],
		groups: &GroupRows,
		ctx: &QueryContext,
	) -> Result<(), ValueError> {
		let argument = match &self.input {
			SlotInput::Column {
				name,
				fragment,
			} => {
				let index = columns
					.schema_ref()
					.fields()
					.iter()
					.position(|field| field.name() == name)
					.ok_or_else(|| error!(query::column_not_found(fragment.clone())))?;
				(columns.schema_ref().fields()[index].clone(), columns.column(index).clone())
			}
			SlotInput::Expression(index) => inputs[*index].clone(),
		};
		let view = ColumnView::try_from(&argument)?;
		if !self.is_typed {
			self.accumulator = self.typed_accumulator(view.get_type(), ctx)?;
			self.is_typed = true;
		}
		for (row, group) in rows_in_order(groups) {
			self.accumulator.update_value(group, &[view.get_value(row_of(view.len(), row))])?;
		}
		Ok(())
	}

	fn typed_accumulator(
		&self,
		input_type: ValueType,
		ctx: &QueryContext,
	) -> Result<Box<dyn Accumulator>, ValueError> {
		let input_types = [input_type];
		let mut fn_ctx = FunctionContext {
			fragment: self.name.clone(),
			identity: ctx.identity,
			row_count: 0,
			runtime_context: &ctx.services.runtime_context,
			statement: &ctx.statement,
			input_types: &input_types,
		};
		let accumulator = parity::accumulator(self.function.as_ref(), &mut fn_ctx, &self.literals)?;
		accumulator.ok_or_else(|| {
			RoutineError::FunctionExecutionFailed {
				function: self.name.clone(),
				reason: format!("Function {} is not an aggregate", self.function.info().name),
			}
			.into()
		})
	}

	fn finalize(mut self, dict: &GroupKeyDict, name: &str) -> Result<(FieldRef, ArrayRef), ValueError> {
		let (value_type, values) = self.accumulator.finalize_value()?;
		align_values(dict, value_type, values, name)
	}
}

fn rows_in_order(groups: &GroupRows) -> Vec<(usize, GroupId)> {
	let mut rows: Vec<(usize, GroupId)> =
		groups.iter().flat_map(|(group, indices)| indices.iter().map(move |index| (*index, *group))).collect();
	rows.sort_by_key(|(index, _)| *index);
	rows
}

pub(crate) enum Projection {
	Group {
		column: String,
		alias: Fragment,
	},
	Computed {
		alias: Fragment,
		expression: Expression,
	},
}

struct SlotCall {
	call: CallExpression,
	name: Fragment,
}

struct Aggregation {
	keys: Vec<String>,
	projections: Vec<Projection>,
	slots: Vec<AggregateSlot>,
	inputs: Vec<ResolvedExpr>,
}

pub(crate) struct AggregateNode {
	input: Box<dyn QueryNode>,
	by: Vec<Expression>,
	map: Vec<Expression>,
	aggregation: Option<Aggregation>,
	headers: Option<ColumnHeaders>,
	context: Option<Arc<QueryContext>>,
}

impl AggregateNode {
	pub fn new(
		input: Box<dyn QueryNode>,
		by: Vec<Expression>,
		map: Vec<Expression>,
		context: Arc<QueryContext>,
	) -> Self {
		Self {
			input,
			by,
			map,
			aggregation: None,
			headers: None,
			context: Some(context),
		}
	}

	#[instrument(level = "trace", skip_all, name = "volcano::aggregate::accumulate")]
	fn accumulate<'a>(
		input: &mut Box<dyn QueryNode>,
		rx: &mut Transaction<'a>,
		ctx: &mut QueryContext,
		aggregation: &mut Aggregation,
		dict: &mut GroupKeyDict,
		key_types: &mut Vec<Option<FieldType>>,
	) -> Result<(), ValueError> {
		let keys: Vec<&str> = aggregation.keys.iter().map(String::as_str).collect();
		let mut charged = 0usize;
		while let Some(columns) = input.next(rx, ctx)? {
			if key_types.is_empty() {
				for key in &keys {
					let index = columns
						.schema_ref()
						.index_of(key)
						.ok()
						.or_else(|| sumtype_tag_index(&columns, key));
					key_types.push(match index {
						Some(index) => Some(from_field(columns.schema_ref().field(index))?),
						None => None,
					});
				}
				let aliases =
					aggregation.projections.iter().filter_map(|projection| match projection {
						Projection::Group {
							alias,
							..
						} => Some(alias),
						Projection::Computed {
							..
						} => None,
					});
				for (key_type, alias) in key_types.iter().zip(aliases) {
					if let Some(ty) =
						key_type.as_ref().and_then(|field_type| field_type.value_type.as_ref())
						&& !ty.is_scalar()
					{
						return Err(error!(operation::aggregate_group_by_unkeyable(
							alias.clone(),
							ty.clone()
						)));
					}
				}
			}
			let groups = group_by(&columns, &keys, dict)?;

			let row_count = columns.num_rows();
			let evaluation = eval_context_from_query(ctx).with_eval(columns, row_count);
			let inputs = ResolvedExpr::evaluate_each(
				&evaluation,
				&aggregation.inputs.iter().collect::<Vec<_>>(),
			)?;
			let columns = evaluation.batch;

			for slot in aggregation.slots.iter_mut() {
				slot.update(&columns, &inputs, &groups, ctx)?;
			}

			let state = dict.heap_size()
				+ aggregation.slots.iter().map(|slot| slot.accumulator.heap_size()).sum::<usize>();
			charge_query_memory_bytes(&ctx.memory, &mut charged, state)?;
		}

		Ok(())
	}

	#[instrument(level = "trace", skip_all, name = "volcano::aggregate::finalize")]
	fn finalize(
		projections: Vec<Projection>,
		slots: Vec<AggregateSlot>,
		keys: &[&str],
		dict: &GroupKeyDict,
		key_types: &[Option<FieldType>],
		ctx: &QueryContext,
	) -> Result<Vec<(FieldRef, ArrayRef)>, ValueError> {
		let slot_columns = slots
			.into_iter()
			.enumerate()
			.map(|(idx, slot)| slot.finalize(dict, &synthetic_aggregate_column_name(idx)))
			.collect::<Result<Vec<_>, ValueError>>()?;
		let evaluation = eval_context_from_query(ctx).with_eval(batch(slot_columns)?, dict.len());
		let mut result_columns = Vec::new();

		for projection in projections {
			match projection {
				Projection::Group {
					alias,
					column,
					..
				} => {
					let col_idx = keys.iter().position(|k| k == &column).unwrap();
					let key_type = key_types.get(col_idx).cloned().flatten();
					let (field, array) = dict.key_column(
						col_idx,
						key_type.as_ref().and_then(|field_type| field_type.value_type.clone()),
						alias.fragment(),
					)?;
					let field = match key_type.and_then(|field_type| field_type.sumtype) {
						Some(id) => mark_field(&field, id)?,
						None => field,
					};
					result_columns.push((field, array));
				}
				Projection::Computed {
					alias,
					expression,
				} => {
					let lowered = ResolvedExpr::new(expression, "aggregate_output");
					result_columns.push(rename(lowered.evaluate(&evaluation)?, alias.fragment()));
				}
			}
		}

		Ok(result_columns)
	}
}

impl QueryNode for AggregateNode {
	#[instrument(level = "trace", skip_all, name = "volcano::aggregate::initialize")]
	fn initialize<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &QueryContext) -> Result<(), ValueError> {
		let (keys, projections, slots, input_expressions) =
			parse_keys_and_aggregates(&self.by, &self.map, &ctx.services.routines, ctx)?;
		let (input, input_expressions, _) = UdfEvalNode::wrap_if_needed(
			mem::replace(&mut self.input, Box::new(NoopNode)),
			&input_expressions,
			&ctx.symbols,
		);
		self.input = input;

		let inputs = input_expressions
			.into_iter()
			.map(|expression| ResolvedExpr::new(expression, "aggregate_input"))
			.collect();
		self.aggregation = Some(Aggregation {
			keys,
			projections,
			slots,
			inputs,
		});

		self.input.initialize(rx, ctx)?;

		Ok(())
	}

	#[instrument(level = "trace", skip_all, name = "volcano::aggregate::next")]
	fn next<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		ctx: &mut QueryContext,
	) -> Result<Option<RecordBatch>, ValueError> {
		reifydb_assertions! {
			assert!(self.context.is_some(), "AggregateNode::next() called before initialize()");
		}
		let stored_ctx = self.context.as_ref().unwrap();

		if self.headers.is_some() {
			return Ok(None);
		}

		let mut aggregation =
			self.aggregation.take().expect("AggregateNode::next() called before initialize()");

		let mut dict = GroupKeyDict::new();
		let mut key_types = Vec::new();

		Self::accumulate(&mut self.input, rx, ctx, &mut aggregation, &mut dict, &mut key_types)?;

		let keys: Vec<&str> = aggregation.keys.iter().map(String::as_str).collect();
		let result_columns = Self::finalize(
			aggregation.projections,
			aggregation.slots,
			&keys,
			&dict,
			&key_types,
			stored_ctx,
		)?;

		let columns = batch(result_columns)?;
		self.headers = Some(ColumnHeaders::from_batch(&columns));

		Ok(Some(columns))
	}

	fn headers(&self) -> Option<ColumnHeaders> {
		self.headers.clone().or(self.input.headers())
	}
}

#[cfg(test)]
mod tests;
