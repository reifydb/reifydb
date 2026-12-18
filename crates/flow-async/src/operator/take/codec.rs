// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{
	bytes::EncodedBytes,
	envelope::{Envelope, EnvelopeBuilder},
	layout::RowLayout,
	pod::EncodedPodRow,
	shape::{RowFamily, RowShape, RowShapeField},
	view::{Row, RowSlot},
};
use reifydb_core::internal_err;
use reifydb_value::{
	error::ValueError,
	value::{
		Value, datetime::DateTime, row_number::RowNumber, system_columns::SystemColumn,
		value_type::type_spec::TypeSpec,
	},
};

use crate::operator::take::{
	datetime_at, enum_value, none_of, row_numbers_of, stored_constraint, stored_type, stored_value, system_slot,
};

pub(crate) struct TakeInput {
	layout: RowLayout,
	pub(crate) rows: Arc<[Row]>,
	columns: Vec<(String, TypeSpec, RowSlot)>,
}

impl TakeInput {
	pub(crate) fn new(layout: RowLayout, rows: Arc<[Row]>) -> Result<Self, ValueError> {
		let columns = layout
			.user_columns()
			.map(|column| Ok((column.name.clone(), stored_type(column, &rows)?, column.slot)))
			.collect::<Result<Vec<_>, ValueError>>()?;
		Ok(Self {
			layout,
			rows,
			columns,
		})
	}

	pub(crate) fn len(&self) -> usize {
		self.rows.len()
	}

	pub(crate) fn row_numbers(&self) -> Result<Vec<RowNumber>, ValueError> {
		row_numbers_of(&self.layout, &self.rows)
	}

	pub(crate) fn created(&self) -> Vec<Option<DateTime>> {
		let slot = system_slot(&self.layout, SystemColumn::CreatedAt);
		self.rows.iter().map(|row| datetime_at(row, slot)).collect()
	}
}

pub(crate) fn row_shape_for(cache: &mut Option<(Vec<(String, TypeSpec)>, RowShape)>, input: &TakeInput) -> RowShape {
	let key: Vec<(String, TypeSpec)> =
		input.columns.iter().map(|(name, typ, _)| (name.clone(), typ.clone())).collect();
	if let Some((known, shape)) = cache.as_ref()
		&& *known == key
	{
		return shape.clone();
	}
	let fields: Vec<RowShapeField> =
		key.iter().map(|(name, typ)| RowShapeField::new(name.clone(), stored_constraint(typ))).collect();
	let shape = RowShape::new(RowFamily::Pod, fields);
	*cache = Some((key, shape.clone()));
	shape
}

pub(crate) fn encode_take_rows(shape: &RowShape, input: &TakeInput) -> Result<Vec<EncodedBytes>, ValueError> {
	let created = system_slot(&input.layout, SystemColumn::CreatedAt);
	let updated = system_slot(&input.layout, SystemColumn::UpdatedAt);
	let time = system_slot(&input.layout, SystemColumn::Time);
	input.rows
		.iter()
		.zip(input.row_numbers()?)
		.map(|(row, row_number)| {
			let values: Vec<Value> =
				input.columns.iter().map(|(_, _, slot)| stored_value(row.value(*slot))).collect();
			let mut body = shape.allocate_pod();
			shape.set_values(&mut body, &values)?;
			let Some(created_at) = datetime_at(row, created) else {
				return internal_err!(
					"row {:?} reached take without a {}",
					row_number,
					SystemColumn::CreatedAt.name()
				);
			};
			let Some(updated_at) = datetime_at(row, updated) else {
				return internal_err!(
					"row {:?} reached take without a {}",
					row_number,
					SystemColumn::UpdatedAt.name()
				);
			};
			let mut envelope = EnvelopeBuilder::new().created_at(created_at).updated_at(updated_at);
			if let Some(time) = datetime_at(row, time) {
				envelope = envelope.time(time);
			}
			Ok(envelope.build(body.freeze().as_slice()).into_bytes())
		})
		.collect()
}

pub(crate) fn decode_take_row(
	shape: &RowShape,
	output: &RowLayout,
	row_number: RowNumber,
	encoded: &EncodedBytes,
) -> Result<Row, ValueError> {
	let envelope = Envelope::try_view(EncodedPodRow::view(encoded))?;
	let body = envelope.body();
	let values = output
		.columns()
		.iter()
		.map(|column| {
			Ok(match SystemColumn::from_name(&column.name) {
				Some(SystemColumn::RowNumbers) => Value::Uint64(row_number.0),
				Some(SystemColumn::CreatedAt) => match envelope.created_at() {
					Some(at) => Value::DateTime(at),
					None => return internal_err!("a stored take row carries no {}", column.name),
				},
				Some(SystemColumn::UpdatedAt) => match envelope.updated_at() {
					Some(at) => Value::DateTime(at),
					None => return internal_err!("a stored take row carries no {}", column.name),
				},
				Some(SystemColumn::Time) => match envelope.time() {
					Some(time) => Value::DateTime(time),
					None => none_of(column),
				},
				Some(_) => none_of(column),
				None => match shape.fields().iter().position(|field| field.name == column.name) {
					Some(index) => enum_value(
						match shape.get_value(body, index) {
							Value::None {
								..
							} => Value::none_of(shape.fields()[index].constraint.get_type()),
							value => value,
						},
						Some(&column.field_type.value_type),
					),
					None => none_of(column),
				},
			})
		})
		.collect::<Result<_, ValueError>>()?;
	Ok(Row::new(Default::default(), values))
}

pub(crate) fn is_timed(encoded: &EncodedBytes) -> Result<bool, ValueError> {
	Ok(Envelope::try_view(EncodedPodRow::view(encoded))?.time().is_some())
}
