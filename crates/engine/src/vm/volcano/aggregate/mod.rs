// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod parse;

use std::{sync::Arc, vec::IntoIter};

use reifydb_codec::{
	key::serializer::KeySerializer,
	row::{
		layout::RowLayout,
		view::{Row, RowSlot},
	},
};
use reifydb_core::{
	error::{
		CoreError,
		diagnostic::{operation, query},
	},
	expression::{Expression, reference::CallExpression},
	internal_error,
	metrics::heap::HeapSize,
	value::{
		group::{GroupId, GroupKeyDict},
		key::extend_key,
	},
};
use reifydb_evaluate::tree::row::{RowExpr, overlay_row};
use reifydb_flow::aggregate::synthetic_aggregate_column_name;
use reifydb_routine_abi::{Accumulator, Function, LiteralArgument, context::FunctionContext, error::RoutineError};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};
use tracing::instrument;

use crate::vm::volcano::{
	aggregate::parse::parse_keys_and_aggregates,
	query::{QueryContext, QueryNode, charge_query_memory_bytes, eval_context_from_query},
	sort::sumtype_tag_position,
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

enum SlotRead {
	Slot(RowSlot),
	Input(usize),
}

struct BoundSlot {
	read: SlotRead,
	accumulator: Box<dyn Accumulator>,
	output: FieldType,
}

enum Output {
	Group(usize),
	Computed(RowExpr),
}

struct GroupKey {
	slot: RowSlot,
	key_type: ValueType,
}

fn intern(groups: &mut GroupKeyDict, keys: &[GroupKey], row: &Row) -> Result<GroupId, ValueError> {
	let values: Vec<Value> = keys.iter().map(|key| row.value(key.slot)).collect();
	let mut encoded = KeySerializer::new();
	for (key, value) in keys.iter().zip(&values) {
		extend_key(&mut encoded, value, &key.key_type)?;
	}
	Ok(groups.intern(encoded.finish(), || values))
}

fn keep<T>(unbound: &mut Option<ValueError>, result: Result<T, ValueError>) -> Option<T> {
	match result {
		Ok(value) => Some(value),
		Err(error) => {
			unbound.get_or_insert(error);
			None
		}
	}
}

fn bind_keys(keys: &[String], projections: &[Projection], layout: &RowLayout) -> Result<Vec<GroupKey>, ValueError> {
	let found: Vec<Option<usize>> =
		keys.iter().map(|key| layout.position(key).or_else(|| sumtype_tag_position(layout, key))).collect();
	let aliases = projections.iter().filter_map(|projection| match projection {
		Projection::Group {
			alias,
			..
		} => Some(alias),
		Projection::Computed {
			..
		} => None,
	});
	for (index, alias) in found.iter().zip(aliases) {
		if let Some(field_type) = index.map(|index| &layout.columns()[index].field_type)
			&& *field_type != FieldType::optional_any()
			&& !field_type.value_type.is_scalar()
		{
			return Err(error!(operation::aggregate_group_by_unkeyable(
				alias.clone(),
				field_type.value_type.clone()
			)));
		}
	}
	keys.iter()
		.zip(found)
		.map(|(key, index)| {
			let index = index.ok_or_else(|| {
				ValueError::from(CoreError::FrameError {
					message: format!("Column '{}' not found", key),
				})
			})?;
			let column = &layout.columns()[index];
			Ok(GroupKey {
				slot: column.slot,
				key_type: column.field_type.value_type.clone(),
			})
		})
		.collect()
}

fn key_field_type(key: &str, layout: &RowLayout) -> FieldType {
	match layout.position(key).or_else(|| sumtype_tag_position(layout, key)) {
		Some(index) => layout.columns()[index].field_type.clone(),
		None => FieldType::from(ValueType::Any),
	}
}

fn bind_slot(
	slot: AggregateSlot,
	layout: &RowLayout,
	inputs: &[Option<RowExpr>],
	ctx: &QueryContext,
) -> Result<BoundSlot, ValueError> {
	let (read, input) = match &slot.input {
		SlotInput::Column {
			name,
			fragment,
		} => {
			let index = layout
				.position(name)
				.ok_or_else(|| error!(query::column_not_found(fragment.clone())))?;
			let column = &layout.columns()[index];
			(SlotRead::Slot(column.slot), column.field_type.clone())
		}
		SlotInput::Expression(index) => {
			let field_type = match &inputs[*index] {
				Some(expression) => expression.field_type()?,
				None => FieldType::from(ValueType::Any),
			};
			(SlotRead::Input(*index), field_type)
		}
	};
	let input_types = [TypeSpec {
		value_type: input.value_type.clone(),
		optional: input.optional,
	}];
	let mut fn_ctx = FunctionContext {
		fragment: slot.name.clone(),
		identity: ctx.identity,
		runtime_context: &ctx.services.runtime_context,
		statement: &ctx.statement,
		input_types: &input_types,
	};
	let accumulator = slot.function.accumulator(&mut fn_ctx, &slot.literals)?.ok_or_else(|| {
		ValueError::from(RoutineError::FunctionExecutionFailed {
			function: slot.name.clone(),
			reason: format!("Function {} is not an aggregate", slot.function.info().name),
		})
	})?;
	let output = slot.function.accumulator_output(&slot.name, &input, &slot.literals)?;
	Ok(BoundSlot {
		read,
		accumulator,
		output,
	})
}

fn fit(value: Value, field_type: &FieldType) -> Value {
	match (value, &field_type.value_type) {
		(
			Value::None {
				..
			},
			inner,
		) => Value::none_of(inner.clone()),
		(
			Value::Decimal(decimal),
			ValueType::Decimal {
				precision,
				scale,
			},
		) => {
			let fitted = decimal
				.fits(precision.value(), scale.value())
				.or_else(|| decimal.round_to_scale(scale.value()))
				.unwrap_or(decimal);
			Value::Decimal(fitted)
		}
		(value, _) => value,
	}
}

fn align(groups: &GroupKeyDict, slot: &mut BoundSlot) -> Result<Vec<Value>, ValueError> {
	let (_, produced) = slot.accumulator.finalize()?;
	let mut by_group: Vec<Option<Value>> = vec![None; groups.len()];
	for (group, value) in produced {
		if let Some(entry) = by_group.get_mut(group.index()) {
			*entry = Some(value);
		}
	}
	by_group.into_iter()
		.enumerate()
		.map(|(index, value)| {
			value.map(|value| fit(value, &slot.output)).ok_or_else(|| {
				CoreError::FrameError {
					message: format!(
						"Group key {:?} missing in aggregate output",
						groups.key_values(GroupId(index as u32))
					),
				}
				.into()
			})
		})
		.collect()
}

pub(crate) struct AggregateNode {
	input: Box<dyn QueryNode>,
	keys: Vec<GroupKey>,
	inputs: Vec<RowExpr>,
	slots: Vec<BoundSlot>,
	outputs: Vec<Output>,
	unbound: Option<ValueError>,
	layout: RowLayout,
	rows: Option<IntoIter<Row>>,
}

impl AggregateNode {
	#[instrument(level = "trace", skip_all, name = "volcano::aggregate::compile")]
	pub fn new(
		input: Box<dyn QueryNode>,
		by: Vec<Expression>,
		map: Vec<Expression>,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
		let (keys, projections, slots, input_expressions) =
			parse_keys_and_aggregates(&by, &map, &context.services.routines, &context)?;
		let (input, input_expressions, _) =
			UdfEvalNode::wrap_if_needed(input, &input_expressions, &context, rx)?;
		let eval = eval_context_from_query(&context);
		let layout = input.layout();
		let mut unbound = None;

		let group_keys = keep(&mut unbound, bind_keys(&keys, &projections, layout)).unwrap_or_default();
		let inputs: Vec<Option<RowExpr>> = input_expressions
			.iter()
			.map(|expression| keep(&mut unbound, RowExpr::bind(expression, layout, &eval)))
			.collect();
		let mut bound_slots = Vec::with_capacity(slots.len());
		let mut slot_columns = Vec::with_capacity(slots.len());
		for (index, slot) in slots.into_iter().enumerate() {
			let output = match keep(&mut unbound, bind_slot(slot, layout, &inputs, &context)) {
				Some(bound) => {
					let output = bound.output.clone();
					bound_slots.push(bound);
					output
				}
				None => FieldType::from(ValueType::Any),
			};
			slot_columns.push((synthetic_aggregate_column_name(index), output));
		}
		let slot_layout = RowLayout::overlay(slot_columns)?;

		let mut outputs = Vec::with_capacity(projections.len());
		let mut columns = Vec::with_capacity(projections.len());
		for projection in projections {
			match projection {
				Projection::Group {
					column,
					alias,
				} => {
					let index = keys.iter().position(|key| key == &column).ok_or_else(|| {
						internal_error!("group column {} is not a key", column)
					})?;
					columns.push((alias.text().to_string(), key_field_type(&column, layout)));
					outputs.push(Output::Group(index));
				}
				Projection::Computed {
					alias,
					expression,
				} => match keep(&mut unbound, RowExpr::bind(&expression, &slot_layout, &eval)) {
					Some(bound) => {
						columns.push((alias.text().to_string(), bound.field_type()?));
						outputs.push(Output::Computed(bound));
					}
					None => columns
						.push((alias.text().to_string(), FieldType::from(ValueType::Any))),
				},
			}
		}

		Ok(Self {
			input,
			keys: group_keys,
			inputs: inputs.into_iter().flatten().collect(),
			slots: bound_slots,
			outputs,
			unbound,
			layout: RowLayout::overlay(columns)?,
			rows: None,
		})
	}

	#[instrument(level = "trace", skip_all, name = "volcano::aggregate::accumulate")]
	fn accumulate<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		ctx: &mut QueryContext,
	) -> Result<GroupKeyDict, ValueError> {
		let mut groups = GroupKeyDict::new();
		let mut charged = 0usize;
		let mut pending = 0u64;
		while let Some(row) = self.input.next(rx, ctx)? {
			if self.unbound.is_some() {
				continue;
			}
			let group = intern(&mut groups, &self.keys, &row)?;
			let values = self
				.inputs
				.iter()
				.map(|expression| expression.eval(&row, &ctx.statement))
				.collect::<Result<Vec<_>, ValueError>>()?;
			for slot in self.slots.iter_mut() {
				let argument = match slot.read {
					SlotRead::Slot(read) => row.value(read),
					SlotRead::Input(index) => values[index].clone(),
				};
				slot.accumulator.update(group, &[argument])?;
			}
			pending += 1;
			if pending >= ctx.batch_size.max(1) {
				pending = 0;
				self.charge(&groups, &mut charged, ctx)?;
			}
		}
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		self.charge(&groups, &mut charged, ctx)?;
		Ok(groups)
	}

	fn charge(&self, groups: &GroupKeyDict, charged: &mut usize, ctx: &QueryContext) -> Result<(), ValueError> {
		let state =
			groups.heap_size() + self.slots.iter().map(|slot| slot.accumulator.heap_size()).sum::<usize>();
		charge_query_memory_bytes(&ctx.memory, charged, state)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::aggregate::finalize")]
	fn finalize(&mut self, groups: &GroupKeyDict, ctx: &QueryContext) -> Result<Vec<Row>, ValueError> {
		let slot_values = self
			.slots
			.iter_mut()
			.map(|slot| align(groups, slot))
			.collect::<Result<Vec<_>, ValueError>>()?;
		let mut rows = Vec::with_capacity(groups.len());
		for group in 0..groups.len() {
			let key_values = groups
				.key_values(GroupId(group as u32))
				.ok_or_else(|| internal_error!("group {} has no key values", group))?;
			let slot_row = overlay_row(slot_values.iter().map(|values| values[group].clone()));
			let values = self
				.outputs
				.iter()
				.map(|output| match output {
					Output::Group(index) => Ok(key_values[*index].clone()),
					Output::Computed(expression) => expression.eval(&slot_row, &ctx.statement),
				})
				.collect::<Result<Vec<_>, ValueError>>()?;
			rows.push(overlay_row(values));
		}
		Ok(rows)
	}
}

impl QueryNode for AggregateNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(level = "trace", skip_all, name = "volcano::aggregate::next")]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		if self.rows.is_none() {
			self.rows = Some(Vec::new().into_iter());
			let groups = self.accumulate(rx, ctx)?;
			let rows = self.finalize(&groups, ctx)?;
			self.rows = Some(rows.into_iter());
		}
		Ok(self.rows.as_mut().and_then(Iterator::next))
	}
}

#[cfg(test)]
mod tests;
