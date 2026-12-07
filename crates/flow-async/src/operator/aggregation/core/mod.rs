// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{borrow::Cow, collections::HashMap, mem::size_of, sync::Arc};

use arrow_array::{Array, ArrayRef, FixedSizeBinaryArray, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array};
use arrow_schema::{Field, FieldRef, SchemaRef};
use reifydb_core::{
	error::diagnostic::flow::aggregate::{
		flow_digest_accuracy_given_for_digest, flow_digest_accuracy_required, flow_digest_input_rejected,
	},
	expression::Expression,
	interface::catalog::flow::OperatorId,
	internal_err,
	metrics::heap::HeapSize,
	value::column::builder::ColumnBuilder,
};
use reifydb_evaluate::{expression::context::EvalContext, tree::ResolvedExpr};
use reifydb_flow::{
	aggregate::{DigestSlots, SlotKind, synthetic_aggregate_column_name},
	context::FlowContext,
};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		constraint::{precision::Precision, scale::Scale},
		container::{primitive, wide_int_array},
		datetime::DateTime,
		digest::{Digest, DigestError},
		row_number::RowNumber,
		value_type::{
			ValueType,
			field::{from_field, named},
		},
	},
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{
	operator::aggregation::accumulator::{
		RowAccumulator,
		numeric::{avg_type, sum_type},
	},
	window::{coord::ByDateTime, engine::tumbling::TumblingEngine, span::WindowSpan},
};

mod build;
mod emit;
mod slots;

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

fn first_seen_values(views: &[ColumnView], hashes: &[Hash128]) -> HashMap<Hash128, Vec<Value>> {
	let mut values = HashMap::new();
	for (row, hash) in hashes.iter().enumerate() {
		values.entry(*hash).or_insert_with(|| views.iter().map(|view| view.get_value(row)).collect());
	}
	values
}

#[derive(Clone, Debug)]
pub enum SlotInput {
	Star,
	Column(String),
	Expr(usize),
	EventTime,
}

fn check_digest_input(function: &str, accuracy: Option<u32>, data: &ColumnView<'_>) -> Result<(), ValueError> {
	if accuracy.is_none() && matches!(data.data, ViewData::Digest { .. }) {
		return Ok(());
	}
	let mut probe: Option<Digest> = None;
	for row in 0..data.len() {
		let value = data.get_value(row);
		match (accuracy, &value) {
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
					None => probe.insert(Digest::new(value.get_type(), accuracy)
						.map_err(|error| digest_input_error(function, error))?),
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
			let name = column.0.name.text();
			(0..slot_count).find(|slot| synthetic_aggregate_column_name(*slot) == name)
		}
		_ => None,
	}
}

#[derive(Debug)]
pub enum SlotColumn {
	Absent,
	Float64(Float64Array),
	Int8(Int8Array),
	Int16(Int16Array),
	Int32(Int32Array),
	Int64(Int64Array),
	Int128(FixedSizeBinaryArray),
	Array(FieldRef, ArrayRef),
	EventTime,
	Owned(Value),
}

fn present_or_none(array: &dyn Array, row: usize, inner: ValueType, read: impl FnOnce() -> Value) -> Value {
	if array.is_null(row) {
		Value::None {
			inner,
		}
	} else {
		read()
	}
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
			SlotColumn::Float64(a) => {
				Some(Cow::Owned(present_or_none(a, self.row, ValueType::Float64, || {
					primitive::get_value(a, self.row)
				})))
			}
			SlotColumn::Int8(a) => Some(Cow::Owned(present_or_none(a, self.row, ValueType::Int8, || {
				primitive::get_value(a, self.row)
			}))),
			SlotColumn::Int16(a) => {
				Some(Cow::Owned(present_or_none(a, self.row, ValueType::Int16, || {
					primitive::get_value(a, self.row)
				})))
			}
			SlotColumn::Int32(a) => {
				Some(Cow::Owned(present_or_none(a, self.row, ValueType::Int32, || {
					primitive::get_value(a, self.row)
				})))
			}
			SlotColumn::Int64(a) => {
				Some(Cow::Owned(present_or_none(a, self.row, ValueType::Int64, || {
					primitive::get_value(a, self.row)
				})))
			}
			SlotColumn::Int128(a) => {
				Some(Cow::Owned(present_or_none(a, self.row, ValueType::Int128, || {
					wide_int_array::get_value::<i128>(a, self.row)
				})))
			}
			SlotColumn::Array(field, array) => Some(Cow::Owned(
				ColumnView::try_from((array, field.as_ref()))
					.unwrap_or_else(|err| {
						panic!("slot {slot} column was checked when its batch was read: {err}")
					})
					.get_value(self.row),
			)),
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
	parent_schema: Option<&SchemaRef>,
	lowered_args: &[ResolvedExpr],
	schema_ctx: &EvalContext,
) -> Option<ValueType> {
	match kind {
		SlotKind::Count {
			..
		} => Some(ValueType::Int64),
		SlotKind::WindowStart | SlotKind::WindowEnd | SlotKind::WindowLast => Some(ValueType::DateTime),
		SlotKind::WindowDuration => Some(ValueType::Duration),
		SlotKind::Min | SlotKind::Max | SlotKind::First | SlotKind::Last => {
			slot_input_type(input, parent_schema, lowered_args, schema_ctx)
		}
		SlotKind::Sum => sum_type(&slot_input_type(input, parent_schema, lowered_args, schema_ctx)?),
		SlotKind::Avg => avg_type(&slot_input_type(input, parent_schema, lowered_args, schema_ctx)?),
		SlotKind::Digest {
			..
		} => None,
	}
}

fn slot_input_type(
	input: &SlotInput,
	parent_schema: Option<&SchemaRef>,
	lowered_args: &[ResolvedExpr],
	schema_ctx: &EvalContext,
) -> Option<ValueType> {
	match input {
		SlotInput::Column(name) => known_inner_type(parent_schema?.field_with_name(name).ok()?),
		SlotInput::Expr(index) => {
			known_inner_type(lowered_args.get(*index)?.output_field(schema_ctx)?.as_ref())
		}
		_ => None,
	}
}

fn known_inner_type(field: &Field) -> Option<ValueType> {
	match from_field(field).ok()?.value_type?.inner_type() {
		ValueType::Any => None,
		inner => Some(inner.clone()),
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

fn typed_column<'v>(
	name: &str,
	declared: Option<ValueType>,
	values: impl Iterator<Item = &'v Value>,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let values: Vec<&Value> = values.collect();
	let column_type = match declared {
		Some(declared) => {
			let family = type_family(declared.inner_type());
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
			declared
		}
		None => values
			.iter()
			.find(|value| !matches!(value, Value::None { .. }))
			.or(values.first())
			.map_or(ValueType::Any, |value| value.get_type()),
	};
	let mut builder = ColumnBuilder::with_capacity(column_type, values.len());
	for value in values {
		builder.push_value(value.clone());
	}
	Ok(builder.finish(name))
}

fn optional_named(name: &str, field: &FieldRef, array: ArrayRef) -> Result<(FieldRef, ArrayRef), ValueError> {
	let mut field_type = from_field(field)?;
	field_type.value_type = field_type.value_type.map(|value_type| match value_type {
		ValueType::Option(_) => value_type,
		other => ValueType::Option(Box::new(other)),
	});
	Ok(named(name, field_type, array))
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
	pub output_schema: SchemaRef,
	pub lowered_group_by: Vec<ResolvedExpr>,
	pub group_names: Vec<String>,
	pub aggregate_output_names: Vec<String>,

	pub slot_kinds: Option<Vec<SlotKind>>,

	pub slot_inputs: Vec<SlotInput>,

	pub lowered_slot_args: Vec<ResolvedExpr>,

	pub lowered_outputs: Vec<ResolvedExpr>,

	bare_outputs: Option<Vec<usize>>,

	slot_types: Vec<Option<ValueType>>,

	all_declared: bool,

	emit_schema: Option<SchemaRef>,

	pub routines: Routines,
	pub runtime_context: RuntimeContext,
	pub(crate) statement: StatementContext,
	tumbling_engine: Option<Box<TumblingEngine<Hash128, ByDateTime, RowAccumulator>>>,
	digests: DigestSlots,
	pub ctx: Arc<FlowContext>,
}

#[cfg(test)]
pub(crate) mod tests;
