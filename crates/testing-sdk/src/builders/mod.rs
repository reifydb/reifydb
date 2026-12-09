// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice;

use arrow_array::RecordBatch;
use reifydb_codec::row::{
	bytes::RowBuilder,
	layout::{LayoutColumn, RowLayout},
	shape::{RowFamily, RowShape, RowShapeField},
	view::{Row as FlowRow, RowBase, RowHeader, RowOverlayIndex, RowSlot},
};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::{id::object::TableId, object::ObjectId},
		change::{Change, ChangeOrigin, Diff, Diffs},
	},
};
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_testing_chaos::operator::event::Row;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		constraint::Constraint,
		datetime::DateTime,
		diff_type::DiffType,
		row_number::RowNumber,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};

pub struct TestRowBuilder {
	row_number: RowNumber,
	values: Vec<Value>,
	shape: Option<RowShape>,
	time: Option<DateTime>,
}

impl TestRowBuilder {
	pub fn new(row_number: impl Into<RowNumber>) -> Self {
		Self {
			row_number: row_number.into(),
			values: Vec::new(),
			shape: None,
			time: None,
		}
	}

	pub fn with_time(mut self, time: DateTime) -> Self {
		self.time = Some(time);
		self
	}

	pub fn with_values(mut self, values: Vec<Value>) -> Self {
		self.values = values;
		self
	}

	pub fn add_value(mut self, value: Value) -> Self {
		self.values.push(value);
		self
	}

	pub fn with_shape(mut self, shape: RowShape) -> Self {
		self.shape = Some(shape);
		self
	}

	pub fn build(self) -> Row {
		let shape = match self.shape {
			Some(shape) => shape,
			None => table_values_shape(self.values.iter().map(Value::get_type)),
		};

		let mut encoded = shape.allocate_table();
		shape.set_values(&mut encoded, &self.values);
		if let Some(time) = self.time {
			encoded.set_time(time);
		}

		Row {
			number: self.row_number,
			encoded: encoded.freeze_bytes(),
			shape,
		}
	}
}

pub struct TestOperatorRowBuilder {
	row_number: RowNumber,
	values: Vec<Value>,
	fields: Option<Vec<RowShapeField>>,
	time: Option<DateTime>,
}

impl TestOperatorRowBuilder {
	pub fn new(row_number: impl Into<RowNumber>) -> Self {
		Self {
			row_number: row_number.into(),
			values: Vec::new(),
			fields: None,
			time: None,
		}
	}

	pub fn with_time(mut self, time: DateTime) -> Self {
		self.time = Some(time);
		self
	}

	pub fn with_values(mut self, values: Vec<Value>) -> Self {
		self.values = values;
		self
	}

	pub fn add_value(mut self, value: Value) -> Self {
		self.values.push(value);
		self
	}

	pub fn with_fields(mut self, fields: Vec<RowShapeField>) -> Self {
		self.fields = Some(fields);
		self
	}

	pub fn build(self) -> Row {
		let fields = self.fields.unwrap_or_else(|| value_fields(self.values.iter().map(Value::get_type)));
		let shape = operator_shape(fields);

		let mut encoded = shape.allocate_operator();
		shape.set_values(&mut encoded, &self.values);
		if let Some(time) = self.time {
			encoded.set_time(time);
		}

		Row {
			number: self.row_number,
			encoded: encoded.freeze_bytes(),
			shape,
		}
	}
}

pub fn value_fields(types: impl IntoIterator<Item = ValueType>) -> Vec<RowShapeField> {
	types.into_iter()
		.enumerate()
		.map(|(i, value_type)| RowShapeField::unconstrained(format!("field{}", i), value_type))
		.collect()
}

fn table_values_shape(types: impl IntoIterator<Item = ValueType>) -> RowShape {
	RowShape::new(RowFamily::Table, value_fields(types))
}

fn operator_shape(fields: Vec<RowShapeField>) -> RowShape {
	RowShape::new(RowFamily::Operator, fields)
}

pub fn table_values_layout(types: impl IntoIterator<Item = ValueType>) -> Result<RowLayout, ValueError> {
	row_layout(&table_values_shape(types))
}

pub fn operator_layout(fields: Vec<RowShapeField>) -> Result<RowLayout, ValueError> {
	row_layout(&operator_shape(fields))
}

pub fn operator_values_layout(types: impl IntoIterator<Item = ValueType>) -> Result<RowLayout, ValueError> {
	operator_layout(value_fields(types))
}

type RunKey = (Vec<(String, ValueType)>, bool);

fn run_key(row: &Row) -> RunKey {
	let fields = row
		.shape
		.fields()
		.iter()
		.map(|field| (field.name.clone(), field.constraint.get_type().inner_type().clone()))
		.collect();
	(fields, row.shape.time(&row.encoded).is_some())
}

pub struct TestChangeBuilder {
	origin: ChangeOrigin,
	diffs: Diffs,
	version: CommitVersion,
	changed_at: DateTime,
	run: Option<(DiffType, RunKey, Vec<FlowRow>, Vec<FlowRow>)>,
}

impl Default for TestChangeBuilder {
	fn default() -> Self {
		Self::new()
	}
}

impl TestChangeBuilder {
	pub fn new() -> Self {
		Self {
			origin: ChangeOrigin::Object(ObjectId::Table(TableId(1))),
			diffs: Diffs::new(),
			version: CommitVersion(1),
			changed_at: DateTime::default(),
			run: None,
		}
	}

	pub fn with_version(mut self, version: CommitVersion) -> Self {
		self.version = version;
		self
	}

	pub fn insert(mut self, row: Row) -> Self {
		self.extend_run(DiffType::Insert, run_key(&row), None, Some(flow_row(&row)));
		self
	}

	pub fn insert_row(self, row_number: impl Into<RowNumber>, values: Vec<Value>) -> Self {
		let row = TestOperatorRowBuilder::new(row_number).with_values(values).build();
		self.insert(row)
	}

	pub fn update(mut self, pre: Row, post: Row) -> Self {
		self.extend_run(DiffType::Update, run_key(&post), Some(flow_row(&pre)), Some(flow_row(&post)));
		self
	}

	pub fn update_row(
		self,
		row_number: impl Into<RowNumber>,
		pre_values: Vec<Value>,
		post_values: Vec<Value>,
	) -> Self {
		let row_number = row_number.into();
		let pre = TestOperatorRowBuilder::new(row_number).with_values(pre_values).build();
		let post = TestOperatorRowBuilder::new(row_number).with_values(post_values).build();
		self.update(pre, post)
	}

	pub fn remove(mut self, row: Row) -> Self {
		self.extend_run(DiffType::Remove, run_key(&row), Some(flow_row(&row)), None);
		self
	}

	pub fn remove_row(self, row_number: impl Into<RowNumber>, values: Vec<Value>) -> Self {
		let row = TestOperatorRowBuilder::new(row_number).with_values(values).build();
		self.remove(row)
	}

	pub fn build(mut self) -> Change {
		self.close_run();
		Change {
			origin: self.origin,
			diffs: self.diffs,
			version: ChangeVersion::from(self.version),
			changed_at: self.changed_at,
		}
	}
}

impl TestChangeBuilder {
	fn extend_run(&mut self, kind: DiffType, shape: RunKey, pre: Option<FlowRow>, post: Option<FlowRow>) {
		let joins = matches!(&self.run, Some((run_kind, run_shape, ..)) if *run_kind == kind && *run_shape == shape);
		if !joins {
			self.close_run();
			self.run = Some((kind, shape, Vec::new(), Vec::new()));
		}
		let (_, _, pres, posts) = self.run.as_mut().expect("a run is open after the check above");
		pres.extend(pre);
		posts.extend(post);
	}

	fn close_run(&mut self) {
		let Some((kind, _, pres, posts)) = self.run.take() else {
			return;
		};
		self.diffs.push(match kind {
			DiffType::Insert => Diff::insert(posts),
			DiffType::Update => Diff::update(pres, posts),
			DiffType::Remove => Diff::remove(pres),
		});
	}
}

fn flow_row(row: &Row) -> FlowRow {
	FlowRow::new(
		vec![RowBase::new(row.encoded.clone(), row.shape.clone(), row.number)].into(),
		vec![Value::Uint64(row.number.0)].into(),
	)
}

pub fn row_batch(row: &Row) -> Result<RecordBatch, ValueError> {
	collect_batch(&row_layout(&row.shape)?, slice::from_ref(&flow_row(row)))
}

pub fn row_layout(shape: &RowShape) -> Result<RowLayout, ValueError> {
	let mut columns = Vec::with_capacity(shape.fields().len() + 4);
	for (index, field) in shape.fields().iter().enumerate() {
		let declared = field.constraint.get_type();
		let field_type = match field.constraint.constraint() {
			Some(Constraint::Dictionary(dictionary, _)) => FieldType {
				value_type: Some(match declared {
					ValueType::Option(_) => ValueType::Option(Box::new(ValueType::DictionaryId)),
					_ => ValueType::DictionaryId,
				}),
				dictionary_id: Some(*dictionary),
				..FieldType::default()
			},
			_ => FieldType {
				value_type: Some(declared),
				..FieldType::default()
			},
		};
		columns.push(LayoutColumn {
			name: field.name.clone(),
			field_type,
			slot: RowSlot::Base {
				base: 0,
				index: u16::try_from(index).expect("a test row shape has at most u16 fields"),
			},
		});
	}
	let stamp = |column: SystemColumn, slot: RowSlot| LayoutColumn {
		name: column.name().to_string(),
		field_type: FieldType {
			value_type: Some(column.ty()),
			..FieldType::default()
		},
		slot,
	};
	columns.push(stamp(SystemColumn::RowNumbers, RowSlot::Overlay(RowOverlayIndex::try_from(0usize)?)));
	let carried = shape.family().system_columns();
	for (column, header) in
		[(SystemColumn::CreatedAt, RowHeader::CreatedAt), (SystemColumn::UpdatedAt, RowHeader::UpdatedAt)]
	{
		if carried.contains(&column) {
			columns.push(stamp(
				column,
				RowSlot::Header {
					base: 0,
					value: header,
				},
			));
		}
	}
	columns.push(stamp(
		SystemColumn::Time,
		RowSlot::Header {
			base: 0,
			value: RowHeader::Time,
		},
	));
	Ok(RowLayout::new(columns))
}

pub mod helpers {
	use reifydb_core::interface::change::Change;
	use reifydb_value::value::row_number::RowNumber;

	use super::*;

	pub fn int_row(row_number: impl Into<RowNumber>, value: i8) -> Row {
		TestRowBuilder::new(row_number).with_values(vec![Value::Int64(value as i64)]).build()
	}

	pub fn insert_change(row: Row) -> Change {
		TestChangeBuilder::new().insert(row).build()
	}

	pub fn batch_insert_change(rows: Vec<Row>) -> Change {
		let mut builder = TestChangeBuilder::new();
		for row in rows {
			builder = builder.insert(row);
		}
		builder.build()
	}
}

#[cfg(test)]
pub mod tests;
