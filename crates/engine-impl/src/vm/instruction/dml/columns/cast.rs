// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::view::{Row, RowSlot};
use reifydb_model::{
	error::CoreError,
	interface::{catalog::column::Column, resolved::column::ResolvedColumn},
	internal_error,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{Value, constraint::Constraint},
};

use crate::vm::{
	instruction::dml::{
		coerce::{coerce_value_to_column_type, key_out_of_range},
		columns::{CastRows, ColumnPipeline, fill_sequences, input_value},
	},
	services::Services,
};

impl ColumnPipeline<'_> {
	pub(crate) fn cast_row(
		&self,
		row: &Row,
		slots: &[Option<RowSlot>],
		cast: &mut CastRows,
	) -> Result<(), ValueError> {
		let mut values = Vec::with_capacity(self.columns.len());
		let mut filled = Vec::new();
		for (index, (column, slot)) in self.columns.iter().zip(slots).enumerate() {
			if self.keeps_stored && slot.is_none() {
				values.push(Value::none());
				continue;
			}
			let input = input_value(row, *slot);
			if self.fills(column) && input.as_ref().is_none_or(|value| matches!(value, Value::None { .. }))
			{
				filled.push(index);
				values.push(Value::none());
				continue;
			}
			let cell = ColumnCell {
				pipeline: self,
				column,
			};
			values.push(cell.cast(input.unwrap_or_else(Value::none))?);
		}
		if let Some(key) = self.series_key
			&& let Some(index) = self.columns.iter().position(|column| column.name == key.column())
			&& !filled.contains(&index)
		{
			let value = &values[index];
			if !matches!(value, Value::None { .. }) && key.key_to_u64(value.clone()).is_none() {
				return Err(key_out_of_range(key, value));
			}
		}
		cast.push(values, filled);
		Ok(())
	}

	pub(crate) fn fill_sequences(
		&self,
		services: &Services,
		txn: &mut Transaction<'_>,
		cast: &mut CastRows,
	) -> Result<(), ValueError> {
		match self.sequences {
			Some(object) => fill_sequences(&services.catalog, txn, self.columns, object, cast),
			None => Ok(()),
		}
	}

	fn fills(&self, column: &Column) -> bool {
		let generated = self.series_key.is_some_and(|key| key.column() == column.name);
		generated || (self.sequences.is_some() && column.auto_increment)
	}
}

struct ColumnCell<'a> {
	pipeline: &'a ColumnPipeline<'a>,
	column: &'a Column,
}

impl ColumnCell<'_> {
	fn cast(&self, value: Value) -> Result<Value, ValueError> {
		let ident = self.pipeline.fragments.column(&self.column.name);
		let resolved = self.resolve(&ident)?;
		let target = self.column.constraint.get_type();
		let mut value = coerce_value_to_column_type(value, target, resolved, self.pipeline.context)?;
		self.check_constraint(&mut value, ident)?;
		if let Some(error) = self.tag_out_of_range(&value) {
			return Err(error);
		}
		Ok(value)
	}

	fn resolve(&self, ident: &Fragment) -> Result<ResolvedColumn, ValueError> {
		let source = self.pipeline.context.source.clone().ok_or_else(|| {
			internal_error!("a write into column {} has no target object", self.column.name)
		})?;
		Ok(ResolvedColumn::new(ident.clone(), source, self.column.clone()))
	}

	fn check_constraint(&self, value: &mut Value, ident: Fragment) -> Result<(), ValueError> {
		if let Err(mut error) = self.column.constraint.coerce(value) {
			error.0.fragment = ident;
			return Err(error);
		}
		Ok(())
	}

	fn tag_out_of_range(&self, value: &Value) -> Option<ValueError> {
		let column = self.column;
		let (Some(Constraint::SumType(id)), Value::Uint8(tag)) = (column.constraint.constraint(), value) else {
			return None;
		};
		let Some(valid) = self.pipeline.variant_tags.get(id) else {
			return Some(internal_error!("column {} has no variant tags for sumtype {}", column.name, id));
		};
		(!valid.contains(tag)).then(|| {
			CoreError::SumTypeTagOutOfRange {
				fragment: self.pipeline.fragments.column(&column.name),
				tag: *tag,
				valid: valid.clone(),
			}
			.into()
		})
	}
}
