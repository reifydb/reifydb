// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	key::serializer::KeySerializer,
	row::{
		layout::{LayoutColumn, RowLayout},
		view::{Row, RowSlot},
	},
};
use reifydb_flow::{
	error::FlowSinkError,
	operator::source::{decode_ids, decoded_type, dictionary_column},
};
use reifydb_model::{interface::catalog::dictionary::Dictionary, internal_err, value::key::extend_key};
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_rql_evaluate::tree::row::RowExpr;
use reifydb_rql_expression::Expression;
use reifydb_value::{
	error::ValueError,
	util::hash::{Hash128, xxh3_128},
	value::{
		Value,
		datetime::DateTime,
		dictionary::DictionaryId,
		row_number::RowNumber,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};
use smallvec::SmallVec;

use crate::operator::{
	host::HostContext,
	take::{stored_value, system_slot},
};

#[derive(Clone)]
pub(crate) struct SideRows {
	layout: RowLayout,
	rows: Arc<[Row]>,
	numbers: Option<Arc<[RowNumber]>>,
}

impl SideRows {
	pub(crate) fn new(layout: &RowLayout, rows: Arc<[Row]>) -> Result<Self, ValueError> {
		let read = rows_layout(layout, &rows)?;
		let columns: Vec<LayoutColumn> = read
			.columns()
			.iter()
			.filter(|column| match SystemColumn::from_name(&column.name) {
				None | Some(SystemColumn::RowNumbers) => true,
				Some(_) => {
					rows.is_empty()
						|| rows.iter().any(|row| {
							!matches!(row.value(column.slot), Value::None { .. })
						})
				}
			})
			.cloned()
			.collect();
		let layout = RowLayout::new(columns);
		let numbers = match system_slot(&layout, SystemColumn::RowNumbers) {
			Some(slot) => Some(rows
				.iter()
				.map(|row| match row.value(slot) {
					Value::Uint64(number) => Ok(RowNumber(number)),
					other => internal_err!("a row number holds {}", other.get_type()),
				})
				.collect::<Result<Arc<[RowNumber]>, ValueError>>()?),
			None => None,
		};
		Ok(Self {
			layout,
			rows,
			numbers,
		})
	}

	pub(crate) fn empty() -> Self {
		Self {
			layout: RowLayout::empty(),
			rows: Arc::from(Vec::new()),
			numbers: None,
		}
	}

	pub(crate) fn num_rows(&self) -> usize {
		self.rows.len()
	}

	pub(crate) fn layout(&self) -> &RowLayout {
		&self.layout
	}

	pub(crate) fn rows(&self) -> &[Row] {
		&self.rows
	}

	pub(crate) fn row_numbers(&self) -> Result<&[RowNumber], ValueError> {
		match &self.numbers {
			Some(numbers) => Ok(numbers),
			None => internal_err!("system column {} is missing", SystemColumn::RowNumbers.name()),
		}
	}

	pub(crate) fn times(&self) -> Vec<Option<DateTime>> {
		let Some(slot) = system_slot(&self.layout, SystemColumn::Time) else {
			return Vec::new();
		};
		self.rows
			.iter()
			.map(|row| match row.value(slot) {
				Value::DateTime(at) => Some(at),
				_ => None,
			})
			.collect()
	}

	pub(crate) fn take(&self, indices: &[usize]) -> Self {
		if indices.len() == self.rows.len() && indices.iter().enumerate().all(|(index, &row)| index == row) {
			return self.clone();
		}
		Self {
			layout: self.layout.clone(),
			rows: indices.iter().map(|&index| self.rows[index].clone()).collect(),
			numbers: self
				.numbers
				.as_ref()
				.map(|numbers| indices.iter().map(|&index| numbers[index]).collect()),
		}
	}
}

pub(crate) fn decode_side(
	host: &mut dyn HostContext,
	layout: &RowLayout,
	rows: Arc<[Row]>,
	kept: &[(String, DictionaryId)],
) -> Result<SideRows, ValueError> {
	let mut decoded: Vec<(usize, Dictionary)> = Vec::new();
	for (index, column) in layout.columns().iter().enumerate() {
		let Some(id) = dictionary_column(&column.field_type) else {
			continue;
		};
		if kept.iter().any(|(name, kept)| *name == column.name && *kept == id) {
			continue;
		}
		let dictionary = host.dictionary(id)?.ok_or_else(|| {
			ValueError::from(FlowSinkError::DictionaryNotFound {
				dictionary_id: format!("{:?}", id),
				column: column.name.clone(),
			})
		})?;
		decoded.push((index, dictionary));
	}
	if decoded.is_empty() || rows.is_empty() {
		return SideRows::new(layout, rows);
	}
	let read = rows_layout(layout, &rows)?;
	let mut values: Vec<Vec<Value>> = rows.iter().map(|row| read.values(row).into_vec()).collect();
	for (index, dictionary) in &decoded {
		let ids: Vec<Value> = values.iter().map(|row| row[*index].clone()).collect();
		for (row, value) in values.iter_mut().zip(decode_ids(host, dictionary, &ids)?) {
			row[*index] = value;
		}
	}
	let decoded_columns = layout
		.columns()
		.iter()
		.enumerate()
		.map(|(index, column)| {
			let field_type = match decoded.iter().any(|(at, _)| *at == index) {
				true => FieldType {
					value_type: decoded_type(column)?.spec().value_type,
					optional: column.field_type.optional,
					bytes_max: None,
					dictionary_id: None,
					sumtype: None,
					none_only: false,
				},
				false => column.field_type.clone(),
			};
			Ok((column.name.clone(), field_type))
		})
		.collect::<Result<Vec<_>, ValueError>>()?;
	let decoded_layout = RowLayout::overlay(decoded_columns)?;
	let rows: Arc<[Row]> = values.into_iter().map(|values| Row::new(SmallVec::new(), values.into())).collect();
	SideRows::new(&decoded_layout, rows)
}

pub(crate) fn key_hashes(keys: &[Vec<Value>], row_count: usize) -> Result<Vec<Option<Hash128>>, ValueError> {
	let mut hashes = Vec::with_capacity(row_count);
	for row in 0..row_count {
		let mut bytes = KeySerializer::new();
		let mut defined = true;
		for values in keys {
			match &values[row] {
				Value::None {
					..
				} => defined = false,
				value => extend_key(&mut bytes, &stored_value(value.clone()), &ValueType::Any)?,
			}
		}
		hashes.push(defined.then(|| xxh3_128(bytes.to_encoded_key().as_bytes())));
	}
	Ok(hashes)
}

pub(crate) enum KeyRead {
	Column(String, Option<(RowSlot, FieldType)>),
	Expr(RowExpr),
}

pub(crate) fn access_column_name(expression: &Expression) -> Option<&str> {
	match expression {
		Expression::AccessSource(access) => Some(access.column.name.text()),
		_ => None,
	}
}

pub(crate) fn resolve_column<'a>(layout: &'a RowLayout, name: &str) -> Option<&'a LayoutColumn> {
	let bare = name.strip_prefix('#').unwrap_or(name);
	let find = |wanted: &str| layout.columns().iter().find(|column| column.name == wanted);
	SystemColumn::ALL
		.into_iter()
		.find(|column| &column.name()[1..] == bare)
		.and_then(|column| find(column.name()))
		.or_else(|| find(name))
		.or_else(|| {
			let tag = format!("{name}_tag");
			layout.columns().iter().find(|column| column.name == tag && column.field_type.sumtype.is_some())
		})
}

pub(crate) fn kept_rows(first_admitted: DateTime, rows: &SideRows) -> Vec<usize> {
	let times = rows.times();
	(0..rows.num_rows())
		.filter(|&index| times.get(index).copied().flatten().is_none_or(|time| time >= first_admitted))
		.collect()
}
