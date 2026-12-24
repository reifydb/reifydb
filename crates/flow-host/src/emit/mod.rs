// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::Row,
};
use reifydb_flow_async::operator::{TargetedDiffs, host::HostContext};
use reifydb_model::{interface::change::Diff, internal_err};
use reifydb_sdk::{error::SdkError, flow::port::PortColumn};
use reifydb_value::{
	error::ValueError,
	value::{Value, dictionary::DictionaryId, value_type::ValueType},
};

const SYSTEM_CELLS: usize = 2;

#[derive(Debug, Clone, PartialEq)]
struct EmitColumn {
	name: String,
	value_type: ValueType,
	optional: bool,
	dictionary: Option<DictionaryId>,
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
			.map(|column| EmitColumn {
				name: column.name.clone(),
				value_type: column.type_constraint.get_type(),
				optional: column.type_constraint.is_optional(),
				dictionary: None,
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
		}
	}

	pub(crate) fn check(&self, host: &mut dyn HostContext, diffs: &TargetedDiffs) -> Result<(), ValueError> {
		let mut id_types: Option<Vec<Option<ValueType>>> = None;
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
				let id_types = id_types.get_or_insert_with(|| self.id_types(host));
				for row in rows.iter() {
					self.check_row(row, id_types)?;
				}
			}
		}
		Ok(())
	}

	fn id_types(&self, host: &mut dyn HostContext) -> Vec<Option<ValueType>> {
		self.columns
			.iter()
			.flatten()
			.map(|column| column.dictionary.and_then(|dictionary| host.dictionary_id_type(dictionary)))
			.collect()
	}

	fn check_row(&self, row: &Row, id_types: &[Option<ValueType>]) -> Result<(), ValueError> {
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
		for ((cell, column), id_type) in cells.iter().zip(columns).zip(id_types) {
			self.check_cell(cell, column, *id_type)?;
		}
		Ok(())
	}

	fn check_cell(&self, cell: &Value, column: &EmitColumn, id_type: Option<ValueType>) -> Result<(), ValueError> {
		let matches = match (cell, column.value_type) {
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
			(Value::DictionaryId(id, _), declared) => {
				cell.get_type() == declared && id_type.is_none_or(|id_type| id.id_type() == id_type)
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

fn bound_column(bound: &LayoutColumn) -> EmitColumn {
	EmitColumn {
		name: bound.name.clone(),
		value_type: bound.field_type.value_type,
		optional: bound.field_type.optional,
		dictionary: bound.field_type.dictionary_id,
	}
}

#[cfg(test)]
mod tests;
