// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{borrow::Cow, collections::HashMap, mem::size_of, sync::Arc};

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow::{
	aggregate::{DigestSlots, SlotKind, synthetic_aggregate_index},
	context::FlowContext,
	operator::map::bind_without_layout,
};
use reifydb_flow_window::{coord::ByDateTime, engine::tumbling::TumblingEngine, span::WindowSpan};
use reifydb_model::{
	error::diagnostic::flow::aggregate::{
		flow_digest_accuracy_given_for_digest, flow_digest_accuracy_required, flow_digest_input_rejected,
	},
	interface::catalog::flow::OperatorId,
	internal_err,
	metrics::heap::HeapSize,
};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_evaluate::{expression::context::EvalContext, tree::row::RowExpr};
use reifydb_rql_expression::Expression;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		datetime::DateTime,
		digest::{Digest, DigestError},
		row_number::RowNumber,
		value_type::{ValueType, field::FieldType, scalar::ScalarType},
	},
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::operator::aggregation::accumulator::{
	RowAccumulator,
	numeric::{avg_type, sum_type},
};

mod build;
mod emit;
pub(crate) mod slots;

#[derive(Default)]
pub struct BatchGroups {
	pub hashes: Vec<Hash128>,
	pub values: HashMap<Hash128, Vec<Value>>,
}

impl BatchGroups {
	pub fn row(&self, row: usize) -> (&Hash128, &[Value]) {
		let hash = &self.hashes[row];
		(hash, &self.values[hash])
	}

	pub fn iter(&self) -> impl Iterator<Item = (&Hash128, &[Value])> {
		self.hashes.iter().map(|hash| (hash, self.values[hash].as_slice()))
	}
}

#[derive(Clone, Debug)]
pub enum SlotInput {
	Star,
	Column(String),
	Expr(usize),
	EventTime,
}

fn check_digest_input(function: &str, accuracy: Option<u32>, values: &[Value]) -> Result<(), ValueError> {
	let mut probe: Option<Digest> = None;
	for value in values {
		match (accuracy, value) {
			(
				_,
				Value::None {
					..
				},
			) => {}
			(Some(_), Value::Digest(_)) => {
				return Err(ValueError(Box::new(flow_digest_accuracy_given_for_digest(
					function,
					value.get_type(),
				))));
			}
			(Some(accuracy), value) => {
				let digest = match &mut probe {
					Some(digest) => digest,
					None => {
						let inner =
							ScalarType::try_from(&value.get_type()).map_err(|refused| {
								ValueError(Box::new(flow_digest_input_rejected(
									function,
									format!(
										"digest does not support {} input",
										refused.0
									),
								)))
							})?;
						probe.insert(Digest::new(inner, accuracy)
							.map_err(|error| digest_input_error(function, error))?)
					}
				};
				digest.add_value(value).map_err(|error| digest_input_error(function, error))?;
			}
			(None, Value::Digest(_)) => {}
			(None, value) => {
				return Err(ValueError(Box::new(flow_digest_accuracy_required(
					function,
					value.get_type(),
				))));
			}
		}
	}
	Ok(())
}

fn digest_input_error(function: &str, error: DigestError) -> ValueError {
	ValueError(Box::new(flow_digest_input_rejected(function, error.to_string())))
}

fn bare_slot(output: &Expression, slot_count: usize) -> Option<usize> {
	match output {
		Expression::Alias(alias) => bare_slot(&alias.expression, slot_count),
		Expression::Column(column) => {
			synthetic_aggregate_index(column.0.name.text()).filter(|slot| *slot < slot_count)
		}
		_ => None,
	}
}

#[derive(Debug)]
pub enum SlotColumn {
	Absent,
	Values(Vec<Value>),
	EventTime,
	Owned(Value),
}

#[derive(Debug)]
pub struct SlotColumns(pub(crate) Vec<SlotColumn>);

#[derive(Clone, Debug)]
pub struct SlotRow {
	columns: Arc<SlotColumns>,
	row: usize,
	event_time: DateTime,
}

impl SlotRow {
	pub fn new(columns: Arc<SlotColumns>, row: usize, event_time: DateTime) -> Self {
		Self {
			columns,
			row,
			event_time,
		}
	}

	pub fn width(&self) -> usize {
		self.columns.0.len()
	}

	pub fn cell(&self, slot: usize) -> Option<Cow<'_, Value>> {
		match &self.columns.0[slot] {
			SlotColumn::Absent => None,
			SlotColumn::Values(values) => Some(Cow::Borrowed(&values[self.row])),
			SlotColumn::EventTime => Some(Cow::Owned(Value::DateTime(self.event_time))),
			SlotColumn::Owned(value) => Some(Cow::Borrowed(value)),
		}
	}

	fn owned_cells(&self) -> Vec<Option<Value>> {
		(0..self.width()).map(|slot| self.cell(slot).map(Cow::into_owned)).collect()
	}
}

#[derive(Serialize, Deserialize)]
struct StoredSlotRow {
	cells: Vec<Option<Value>>,
	event_time: DateTime,
}

impl Serialize for SlotRow {
	fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
	where
		S: Serializer,
	{
		StoredSlotRow {
			cells: self.owned_cells(),
			event_time: self.event_time,
		}
		.serialize(serializer)
	}
}

impl<'de> Deserialize<'de> for SlotRow {
	fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
	where
		D: Deserializer<'de>,
	{
		let stored = StoredSlotRow::deserialize(deserializer)?;
		let columns = stored
			.cells
			.into_iter()
			.map(|cell| match cell {
				Some(value) => SlotColumn::Owned(value),
				None => SlotColumn::Absent,
			})
			.collect();
		Ok(SlotRow::new(Arc::new(SlotColumns(columns)), 0, stored.event_time))
	}
}

impl HeapSize for SlotRow {
	fn heap_size(&self) -> usize {
		let cells = self.owned_cells();
		cells.len() * size_of::<Option<Value>>() + cells.iter().map(HeapSize::heap_size).sum::<usize>()
	}
}

pub struct SlotViews(Arc<SlotColumns>);

impl SlotViews {
	pub fn contribution(&self, row_idx: usize, event_time: DateTime) -> SlotRow {
		SlotRow::new(self.0.clone(), row_idx, event_time)
	}
}

fn declared_slot_type(
	kind: SlotKind,
	input: &SlotInput,
	parent_layout: Option<&RowLayout>,
	args: &[Expression],
	layout_ctx: &EvalContext,
) -> Result<Option<ValueType>, ValueError> {
	let input_type = || slot_input_type(input, parent_layout, args, layout_ctx);
	Ok(match kind {
		SlotKind::Count {
			..
		} => Some(ValueType::Int64),
		SlotKind::WindowStart | SlotKind::WindowEnd | SlotKind::WindowLast => Some(ValueType::DateTime),
		SlotKind::WindowDuration => Some(ValueType::Duration),
		SlotKind::Min | SlotKind::Max | SlotKind::First | SlotKind::Last => input_type()?,
		SlotKind::Sum => input_type()?.as_ref().and_then(sum_type),
		SlotKind::Avg => input_type()?.as_ref().and_then(avg_type),
		SlotKind::Digest {
			accuracy,
		} => match (input_type()?, accuracy) {
			(
				Some(
					digest @ ValueType::Digest {
						..
					},
				),
				_,
			) => Some(digest),
			(Some(ValueType::Any), Some(accuracy)) => Some(ValueType::Digest {
				inner: None,
				accuracy,
			}),
			(Some(inner), Some(accuracy)) => {
				ScalarType::try_from(&inner).ok().map(|inner| ValueType::digest(inner, accuracy))
			}
			_ => None,
		},
	})
}

fn slot_input_type(
	input: &SlotInput,
	parent_layout: Option<&RowLayout>,
	args: &[Expression],
	layout_ctx: &EvalContext,
) -> Result<Option<ValueType>, ValueError> {
	Ok(match input {
		SlotInput::Column(name) => parent_layout
			.and_then(|parent_layout| {
				parent_layout.position(name).map(|index| &parent_layout.columns()[index])
			})
			.and_then(|column| known_inner_type(&column.field_type)),
		SlotInput::Expr(index) => {
			let Some(arg) = args.get(*index) else {
				return internal_err!("aggregation slot reads argument {} of {}", index, args.len());
			};
			let field_type = match parent_layout {
				Some(parent_layout) => {
					Some(RowExpr::bind(arg, parent_layout, layout_ctx)?.field_type()?)
				}
				None => bind_without_layout(arg, layout_ctx)?,
			};
			field_type.as_ref().and_then(known_inner_type)
		}
		_ => None,
	})
}

fn known_inner_type(field_type: &FieldType) -> Option<ValueType> {
	match &field_type.value_type {
		ValueType::Any => None,
		value_type => Some(value_type.clone()),
	}
}

fn type_family(value_type: &ValueType) -> ValueType {
	match value_type {
		ValueType::Decimal {
			..
		} => ValueType::decimal(Precision::MAX, Scale::new(0)),
		other => other.clone(),
	}
}

fn value_family(value: &Value) -> Option<ValueType> {
	match value {
		Value::None {
			..
		} => None,
		other => Some(type_family(&other.get_type())),
	}
}

fn type_groups(signatures: Vec<Vec<Option<ValueType>>>) -> Vec<Vec<usize>> {
	let mut groups: Vec<(Vec<Option<ValueType>>, Vec<usize>)> = Vec::new();
	for (index, signature) in signatures.into_iter().enumerate() {
		let fits = |known: &[Option<ValueType>]| {
			known.iter()
				.zip(&signature)
				.all(|(known, next)| known.is_none() || next.is_none() || known == next)
		};
		match groups.iter_mut().find(|(known, _)| fits(known)) {
			Some((known, members)) => {
				for (known, next) in known.iter_mut().zip(&signature) {
					if known.is_none() {
						*known = next.clone();
					}
				}
				members.push(index);
			}
			None => groups.push((signature, vec![index])),
		}
	}
	groups.into_iter().map(|(_, members)| members).collect()
}

fn column_type<'v>(
	name: &str,
	declared: Option<ValueType>,
	values: impl Iterator<Item = &'v Value>,
) -> Result<ValueType, ValueError> {
	let values: Vec<&Value> = values.collect();
	match declared {
		Some(declared) => {
			let family = type_family(&declared);
			if let Some(value) =
				values.iter().find(|value| value_family(value).is_some_and(|got| got != family))
			{
				return internal_err!(
					"aggregation column {} is declared {:?} but holds a {:?}",
					name,
					declared,
					value.get_type()
				);
			}
			Ok(declared)
		}
		None => Ok(values
			.iter()
			.find(|value| !matches!(value, Value::None { .. }))
			.or(values.first())
			.map_or(ValueType::Any, |value| value.get_type())),
	}
}

#[derive(Clone, Debug)]
pub struct EmitRow {
	pub group_values: Vec<Value>,
	pub slot_values: Vec<Value>,
	pub row_number: RowNumber,
	pub span: Option<WindowSpan<ByDateTime>>,
	pub time: Option<DateTime>,
}

fn row_types(row: &EmitRow) -> Vec<Option<ValueType>> {
	row.group_values.iter().chain(&row.slot_values).map(value_family).collect()
}

pub struct Aggregation {
	pub operator: OperatorId,
	pub output_layout: RowLayout,
	pub group_by: Vec<Expression>,
	pub group_names: Vec<String>,
	pub aggregate_output_names: Vec<String>,

	pub slot_kinds: Option<Vec<SlotKind>>,

	pub slot_inputs: Vec<SlotInput>,

	pub slot_args: Vec<Expression>,

	pub outputs: Vec<Expression>,

	bare_outputs: Option<Vec<usize>>,

	slot_types: Vec<Option<ValueType>>,

	all_declared: bool,

	pub routines: Routines,
	pub runtime_context: RuntimeContext,
	pub(crate) statement: StatementContext,
	tumbling_engines: Vec<Box<TumblingEngine<Hash128, ByDateTime, RowAccumulator>>>,
	digests: DigestSlots,
	pub ctx: Arc<FlowContext>,
}

#[cfg(test)]
pub(crate) mod tests;
