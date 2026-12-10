// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	constraint::decode_constraint_info, reader::Reader, row::catalog::EncodedCatalogRow, typeinfo::decode_type_spec,
};
use reifydb_core::{
	interface::catalog::{
		column::{Column, ColumnIndex},
		id::column::ColumnId,
	},
	internal,
	key::column::ColumnsKey,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{constraint::TypeConstraint, dictionary::DictionaryId},
};

use crate::{CatalogStore, store::column::shape::column};

impl CatalogStore {
	pub(crate) fn get_column(rx: &mut Transaction<'_>, column: ColumnId) -> Result<Column, ValueError> {
		let multi = rx.get(&[ColumnsKey::new(column).into()])?.pop().flatten().ok_or_else(|| {
			ValueError(Box::new(internal!(
				"Table column with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				column
			)))
		})?;

		let bytes = EncodedCatalogRow::try_from(multi.bytes)?;

		let id = ColumnId(column::get_id(&bytes));
		let name = column::get_name(&bytes).to_string();
		let index = ColumnIndex(column::get_index(&bytes));
		let auto_increment = column::get_auto_increment(&bytes);

		let dict_id_raw = column::get_dictionary_id(&bytes);
		let dictionary_id = if dict_id_raw == 0 {
			None
		} else {
			Some(DictionaryId(dict_id_raw))
		};

		let item = decode_type_spec(&mut Reader::new(column::get_value_type(&bytes).as_bytes()))
			.unwrap_or_else(|error| panic!("invalid persisted type of column {id:?}: {error}"));
		let constraint = match (
			decode_constraint_info(&mut Reader::new(column::get_constraint(&bytes).as_bytes()))
				.unwrap_or_else(|error| {
					panic!("invalid persisted constraint of column {id:?}: {error}")
				}),
			item.optional,
		) {
			(Some(constraint), false) => TypeConstraint::with_constraint(item.value_type, constraint),
			(Some(constraint), true) => {
				TypeConstraint::optional_with_constraint(item.value_type, constraint)
			}
			(None, false) => TypeConstraint::unconstrained(item.value_type),
			(None, true) => TypeConstraint::optional(item.value_type),
		};

		let properties = Self::list_column_properties(rx, id)?;

		Ok(Column {
			id,
			name,
			constraint,
			index,
			properties,
			auto_increment,
			dictionary_id,
		})
	}
}

#[cfg(test)]
pub mod tests;
