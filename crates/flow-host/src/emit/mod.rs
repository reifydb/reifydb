// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cell::OnceCell,
	mem::{Discriminant, discriminant},
};

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::Row,
};
use reifydb_flow_async::operator::{TargetedDiffs, host::HostContext};
use reifydb_model::{interface::change::Diff, internal_err};
use reifydb_sdk::{error::SdkError, flow::port::PortColumn};
use reifydb_value::{
	error::ValueError,
	value::{
		Value, blob::Blob, date::Date, datetime::DateTime, dictionary::DictionaryId, duration::Duration,
		time::Time, value_type::ValueType,
	},
};

const SYSTEM_CELLS: usize = 2;

#[derive(Debug, Clone, PartialEq)]
struct EmitColumn {
	name: String,
	value_type: ValueType,
	variant: Option<Discriminant<Value>>,
	optional: bool,
	dictionary: Option<DictionaryId>,
	id_type: OnceCell<ValueType>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EmitCheck {
	operator: String,
	declared: bool,
	columns: Option<Vec<EmitColumn>>,
}

impl EmitCheck {
	pub fn declared(operator: &str, output: &[PortColumn]) -> Self {
		let columns = output
			.iter()
			.map(|column| {
				let value_type = column.type_constraint.get_type();
				EmitColumn::new(
					column.name.clone(),
					value_type,
					column.type_constraint.is_optional(),
					None,
				)
			})
			.collect::<Vec<_>>();
		Self {
			operator: operator.to_string(),
			declared: !columns.is_empty(),
			columns: (!columns.is_empty()).then_some(columns),
		}
	}

	pub fn bind(&mut self, output: &RowLayout) {
		if !self.declared {
			self.columns = Some(output.user_columns().map(bound_column).collect());
			return;
		}
		for column in self.columns.iter_mut().flatten() {
			column.dictionary = output
				.user_columns()
				.find(|bound| bound.name == column.name)
				.and_then(|bound| bound.field_type.dictionary_id);
			column.id_type = OnceCell::new();
		}
	}

	pub(crate) fn check(&self, host: &mut dyn HostContext, diffs: &TargetedDiffs) -> Result<(), ValueError> {
		for diff in diffs.iter() {
			if diff.origin().is_some() {
				return internal_err!("{} emits a diff that names an origin", self.operator);
			}
			if let Diff::Update {
				pre,
				post,
				..
			} = diff && pre.len() != post.len()
			{
				return internal_err!(
					"{} emits an update of {} pre rows and {} post rows",
					self.operator,
					pre.len(),
					post.len()
				);
			}
			for rows in [diff.pre(), diff.post()].into_iter().flatten() {
				self.resolve_id_types(host);
				for row in rows.iter() {
					self.check_row(row)?;
				}
			}
		}
		Ok(())
	}

	fn resolve_id_types(&self, host: &mut dyn HostContext) {
		for column in self.columns.iter().flatten() {
			if let (Some(dictionary), None) = (column.dictionary, column.id_type.get())
				&& let Some(id_type) = host.dictionary_id_type(dictionary)
			{
				column.id_type.get_or_init(|| id_type);
			}
		}
	}

	fn check_row(&self, row: &Row) -> Result<(), ValueError> {
		if !row.bases().is_empty() {
			return internal_err!(
				"{} emits a row over {} base rows, an emitted row carries only its own cells",
				self.operator,
				row.bases().len()
			);
		}
		let Some((cells, [Value::Uint64(_), Value::DateTime(_)])) =
			row.overlay().split_last_chunk::<SYSTEM_CELLS>()
		else {
			return internal_err!(
				"{} emits a row of {} cells that does not end in a row number and a time",
				self.operator,
				row.overlay().len()
			);
		};
		let Some(columns) = self.columns.as_ref() else {
			return Ok(());
		};
		if cells.len() != columns.len() {
			return Err(SdkError::DeclarationMismatch(format!(
				"{} emits {} columns but declares {} output columns",
				self.operator,
				cells.len(),
				columns.len()
			))
			.into());
		}
		for (cell, column) in cells.iter().zip(columns) {
			if column.variant != Some(discriminant(cell)) {
				self.check_cell(cell, column)?;
			}
		}
		Ok(())
	}

	fn check_cell(&self, cell: &Value, column: &EmitColumn) -> Result<(), ValueError> {
		let matches = match (cell, column.value_type.clone()) {
			(
				Value::Decimal(decimal),
				ValueType::Decimal {
					precision,
					scale,
				},
			) => decimal.fits(precision.value(), scale.value()).is_some(),
			(
				Value::None {
					..
				},
				ValueType::Any,
			) => true,
			(Value::DictionaryId(id, decoded), ValueType::DictionaryId(declared)) => {
				*decoded == declared
					&& column.id_type.get().is_none_or(|id_type| id.id_type() == *id_type)
			}
			(cell, declared) => cell.get_type() == declared,
		};
		if !matches {
			return Err(SdkError::DeclarationMismatch(format!(
				"{} emits {} of {:?} but declares {} of {:?}",
				self.operator,
				column.name,
				cell.get_type(),
				column.name,
				column.value_type
			))
			.into());
		}
		match cell.is_none() && !column.optional {
			true => internal_err!("column {} is not optional and cannot hold none", column.name),
			false => Ok(()),
		}
	}
}

impl EmitColumn {
	fn new(name: String, value_type: ValueType, optional: bool, dictionary: Option<DictionaryId>) -> Self {
		Self {
			name,
			variant: sole_variant(value_type.clone()),
			value_type,
			optional,
			dictionary,
			id_type: OnceCell::new(),
		}
	}
}

fn bound_column(bound: &LayoutColumn) -> EmitColumn {
	let field_type = &bound.field_type;
	EmitColumn::new(
		bound.name.clone(),
		field_type.value_type.clone(),
		field_type.optional,
		field_type.dictionary_id,
	)
}

fn sole_variant(value_type: ValueType) -> Option<Discriminant<Value>> {
	let cell = match value_type {
		ValueType::Decimal {
			..
		} => return None,
		ValueType::Bool => Value::Bool(false),
		ValueType::Utf8 => Value::Utf8(String::new()),
		ValueType::Blob => Value::Blob(Blob::new(Vec::new())),
		ValueType::Date => Value::Date(Date::default()),
		ValueType::DateTime => Value::DateTime(DateTime::default()),
		ValueType::Time => Value::Time(Time::default()),
		ValueType::Duration => Value::Duration(Duration::default()),
		number => Value::zero_of(&number)?,
	};
	Some(discriminant(&cell))
}

#[cfg(test)]
mod tests;
