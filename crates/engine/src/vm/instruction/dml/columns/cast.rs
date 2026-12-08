// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::view::{Row, RowSlot};
use reifydb_core::{
	error::CoreError,
	interface::{catalog::column::Column, resolved::column::ResolvedColumn},
	internal_error,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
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
			let input = input_value(row, *slot);
			if self.fills(column) && input.as_ref().is_none_or(|value| matches!(value, Value::None { .. }))
			{
				filled.push(index);
				values.push(Value::none());
				continue;
			}
			values.push(self.cast_value(column, input.unwrap_or_else(Value::none))?);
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

	fn cast_value(&self, column: &Column, value: Value) -> Result<Value, ValueError> {
		let ident = self.fragments.column(&column.name);
		let source =
			self.context.source.clone().ok_or_else(|| {
				internal_error!("a write into column {} has no target object", column.name)
			})?;
		let resolved = ResolvedColumn::new(ident.clone(), source, column.clone());
		let mut value =
			coerce_value_to_column_type(value, column.constraint.get_type(), resolved, self.context)?;
		if let Err(mut error) = column.constraint.coerce(&mut value) {
			error.0.fragment = ident;
			return Err(error);
		}
		if let Some(error) = self.tag_out_of_range(column, &value) {
			return Err(error);
		}
		Ok(value)
	}

	fn tag_out_of_range(&self, column: &Column, value: &Value) -> Option<ValueError> {
		let (Some(Constraint::SumType(id)), Value::Uint8(tag)) = (column.constraint.constraint(), value) else {
			return None;
		};
		let Some(valid) = self.variant_tags.get(id) else {
			return Some(internal_error!("column {} has no variant tags for sumtype {}", column.name, id));
		};
		(!valid.contains(tag)).then(|| {
			CoreError::SumTypeTagOutOfRange {
				fragment: self.fragments.column(&column.name),
				tag: *tag,
				valid: valid.clone(),
			}
			.into()
		})
	}
}
