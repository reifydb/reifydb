// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod bind;
pub(crate) mod parse;

use std::{sync::Arc, vec::IntoIter};

use reifydb_codec::{
	key::serializer::KeySerializer,
	row::{layout::RowLayout, view::Row},
};
use reifydb_model::{
	error::CoreError,
	internal_error,
	metrics::heap::HeapSize,
	value::{
		group::{GroupId, GroupKeyDict},
		key::extend_key,
	},
};
use reifydb_routine_abi::{Function, LiteralArgument};
use reifydb_rql_evaluate::tree::row::{RowExpr, overlay_row};
use reifydb_rql_expression::{Expression, reference::CallExpression};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, field::FieldType},
	},
};
use tracing::instrument;

use crate::vm::volcano::{
	aggregate::{
		bind::{BoundSlot, GroupKey, Output, ParsedAggregate, SlotRead, bind_aggregate},
		parse::parse_keys_and_aggregates,
	},
	compile::Mode,
	query::{Next, QueryContext, QueryNode, WaitId, charge_query_memory_bytes},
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

struct Tally {
	groups: GroupKeyDict,
	charged: usize,
	pending: u64,
}

impl Tally {
	fn new() -> Self {
		Self {
			groups: GroupKeyDict::new(),
			charged: 0,
			pending: 0,
		}
	}

	fn count_row(&mut self) {
		self.pending += 1;
	}

	fn is_charge_due(&self, batch_size: u64) -> bool {
		self.pending >= batch_size.max(1)
	}
}

fn intern(groups: &mut GroupKeyDict, keys: &[GroupKey], row: &Row) -> Result<GroupId, ValueError> {
	let values: Vec<Value> = keys.iter().map(|key| row.value(key.slot)).collect();
	let mut encoded = KeySerializer::new();
	for (key, value) in keys.iter().zip(&values) {
		extend_key(&mut encoded, value, &key.key_type)?;
	}
	Ok(groups.intern(encoded.finish(), || values))
}

impl BoundSlot {
	fn align(&mut self, groups: &GroupKeyDict) -> Result<Vec<Value>, ValueError> {
		let (_, produced) = self.accumulator.finalize()?;
		let by_group = spread_by_group(produced, groups);
		let mut values = require_all_groups(by_group, groups)?;
		for value in &mut values {
			fit(value, &self.output);
		}
		Ok(values)
	}
}

fn spread_by_group(produced: Vec<(GroupId, Value)>, groups: &GroupKeyDict) -> Vec<Option<Value>> {
	let mut by_group: Vec<Option<Value>> = vec![None; groups.len()];
	for (group, value) in produced {
		if let Some(entry) = by_group.get_mut(group.index()) {
			*entry = Some(value);
		}
	}
	by_group
}

fn require_all_groups(by_group: Vec<Option<Value>>, groups: &GroupKeyDict) -> Result<Vec<Value>, ValueError> {
	by_group.into_iter()
		.enumerate()
		.map(|(index, value)| {
			value.ok_or_else(|| {
				CoreError::ResultSetError {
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

fn fit(value: &mut Value, field_type: &FieldType) {
	match (&*value, &field_type.value_type) {
		(
			Value::None {
				..
			},
			inner,
		) => *value = Value::none_of(inner.clone()),
		(
			Value::Decimal(decimal),
			ValueType::Decimal {
				precision,
				scale,
			},
		) => {
			let fitted = decimal
				.fits(precision.value(), scale.value())
				.or_else(|| decimal.round_to_scale(scale.value()));
			if let Some(fitted) = fitted {
				*value = Value::Decimal(fitted);
			}
		}
		_ => {}
	}
}

pub(crate) struct AggregateNode {
	input: Box<dyn QueryNode>,
	keys: Vec<GroupKey>,
	inputs: Vec<RowExpr>,
	slots: Vec<BoundSlot>,
	outputs: Vec<Output>,
	unbound: Option<ValueError>,
	layout: RowLayout,
	tally: Option<Tally>,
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
		mode: Mode<'_>,
	) -> Result<Self, ValueError> {
		let (keys, projections, slots, inputs) =
			parse_keys_and_aggregates(&by, &map, &context.services.routines, &context)?;
		let (input, inputs, _) = UdfEvalNode::wrap_if_needed(input, &inputs, &context, rx, mode)?;
		let parsed = ParsedAggregate {
			keys,
			projections,
			slots,
			inputs,
		};
		let bound = bind_aggregate(parsed, input.layout(), &context, rx)?;
		Ok(Self {
			input,
			keys: bound.keys,
			inputs: bound.inputs,
			slots: bound.slots,
			outputs: bound.outputs,
			unbound: bound.unbound,
			layout: bound.layout,
			tally: None,
			rows: None,
		})
	}

	#[instrument(level = "trace", skip_all, name = "volcano::aggregate::accumulate")]
	fn accumulate<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		ctx: &mut QueryContext,
	) -> Result<Result<GroupKeyDict, WaitId>, ValueError> {
		let mut tally = self.tally.take().unwrap_or_else(Tally::new);
		loop {
			match self.input.next(rx, ctx)? {
				Next::Row(row) => self.accumulate_row(&mut tally, &row, ctx)?,
				Next::Done => break,
				Next::Pending(wait) => {
					self.tally = Some(tally);
					return Ok(Err(wait));
				}
			}
		}
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		self.charge(&mut tally, ctx)?;
		Ok(Ok(tally.groups))
	}

	fn accumulate_row(&mut self, tally: &mut Tally, row: &Row, context: &QueryContext) -> Result<(), ValueError> {
		if self.unbound.is_some() {
			return Ok(());
		}
		let group = intern(&mut tally.groups, &self.keys, row)?;
		let values = self.eval_inputs(row, context)?;
		self.update_slots(group, row, &values)?;
		tally.count_row();
		if tally.is_charge_due(context.batch_size) {
			self.charge(tally, context)?;
		}
		Ok(())
	}

	fn eval_inputs(&self, row: &Row, context: &QueryContext) -> Result<Vec<Value>, ValueError> {
		let evaluated = self.inputs.iter().map(|expression| expression.eval(row, &context.statement));
		context.symbols.memory().collect(self.inputs.len(), evaluated)
	}

	fn update_slots(&mut self, group: GroupId, row: &Row, values: &[Value]) -> Result<(), ValueError> {
		for slot in self.slots.iter_mut() {
			let argument = match slot.read {
				SlotRead::Slot(read) => row.value(read),
				SlotRead::Input(index) => values[index].clone(),
			};
			slot.accumulator.update(group, &[argument])?;
		}
		Ok(())
	}

	fn charge(&self, tally: &mut Tally, context: &QueryContext) -> Result<(), ValueError> {
		tally.pending = 0;
		let state = tally.groups.heap_size()
			+ self.slots.iter().map(|slot| slot.accumulator.heap_size()).sum::<usize>();
		charge_query_memory_bytes(&context.memory, &mut tally.charged, state)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::aggregate::finalize")]
	fn finalize(&mut self, groups: &GroupKeyDict, ctx: &QueryContext) -> Result<Vec<Row>, ValueError> {
		let slot_values = self.align_slots(groups)?;
		self.build_rows(groups, &slot_values, ctx)
	}

	fn align_slots(&mut self, groups: &GroupKeyDict) -> Result<Vec<Vec<Value>>, ValueError> {
		self.slots.iter_mut().map(|slot| slot.align(groups)).collect()
	}

	fn build_rows(
		&self,
		groups: &GroupKeyDict,
		slot_values: &[Vec<Value>],
		context: &QueryContext,
	) -> Result<Vec<Row>, ValueError> {
		let mut rows = Vec::with_capacity(groups.len());
		let mut growing = context.symbols.memory().growing();
		for group in 0..groups.len() {
			let key_values = groups
				.key_values(GroupId(group as u32))
				.ok_or_else(|| internal_error!("group {} has no key values", group))?;
			let slot_row = overlay_row(slot_values.iter().map(|values| values[group].clone()));
			let mut values = Vec::with_capacity(self.outputs.len());
			for output in &self.outputs {
				let value = match output {
					Output::Group(index) => key_values[*index].clone(),
					Output::Computed(expression) => {
						expression.eval(&slot_row, &context.statement)?
					}
				};
				growing.add(&value)?;
				values.push(value);
			}
			rows.push(overlay_row(values));
		}
		Ok(rows)
	}

	fn fill_rows<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		context: &mut QueryContext,
	) -> Result<Option<WaitId>, ValueError> {
		let gathered = self.accumulate(rx, context);
		if !matches!(gathered, Ok(Err(_))) {
			self.rows.replace(IntoIter::default());
		}
		let groups = match gathered? {
			Ok(groups) => groups,
			Err(wait) => return Ok(Some(wait)),
		};
		let rows = self.finalize(&groups, context)?;
		let rows = rows.into_iter();
		self.rows.replace(rows);
		Ok(None)
	}

	fn take_row(&mut self) -> Option<Row> {
		self.rows.as_mut().and_then(Iterator::next)
	}
}

impl QueryNode for AggregateNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(level = "trace", skip_all, name = "volcano::aggregate::next")]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError> {
		if self.rows.is_none()
			&& let Some(wait) = self.fill_rows(rx, ctx)?
		{
			return Ok(Next::Pending(wait));
		}
		let row = self.take_row();
		Ok(row.into())
	}

	fn describe(&self) -> (&'static str, String) {
		("AggregateNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		vec![self.input.as_ref()]
	}
}

#[cfg(test)]
mod tests;
