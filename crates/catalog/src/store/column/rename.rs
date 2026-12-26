// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::{column::ColumnIndex, id::column::ColumnId, object::ObjectId},
	key::column::{ColumnKey, ColumnsKey},
};
use reifydb_transaction::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::column::shape::{column, object_column},
};

impl CatalogStore {
	pub(crate) fn rename_column(
		txn: &mut AdminTransaction,
		object: ObjectId,
		column_id: ColumnId,
		new_name: &str,
	) -> Result<(), ValueError> {
		Self::rewrite_column(txn, object, column_id, Some(new_name), None)
	}

	pub(crate) fn move_column(
		txn: &mut AdminTransaction,
		object: ObjectId,
		column_id: ColumnId,
		index: ColumnIndex,
	) -> Result<(), ValueError> {
		Self::rewrite_column(txn, object, column_id, None, Some(index))
	}

	fn rewrite_column(
		txn: &mut AdminTransaction,
		object: ObjectId,
		column_id: ColumnId,
		name: Option<&str>,
		index: Option<ColumnIndex>,
	) -> Result<(), ValueError> {
		if let Some(multi) = txn.get(&[ColumnsKey::new(column_id).into()])?.pop().flatten() {
			let old = EncodedCatalogRow::from(multi.bytes);
			let mut row = column::allocate();
			column::set_id(&mut row, column::get_id(&old));
			column::set_object(&mut row, column::get_object(&old));
			column::set_name(&mut row, name.unwrap_or(column::get_name(&old)));
			column::set_value_type(&mut row, &column::get_value_type(&old));
			column::set_index(&mut row, index.map_or(column::get_index(&old), u8::from));
			column::set_auto_increment(&mut row, column::get_auto_increment(&old));
			column::set_constraint(&mut row, &column::get_constraint(&old));
			column::set_dictionary_id(&mut row, column::get_dictionary_id(&old));
			txn.set(vec![(ColumnsKey::new(column_id).into(), row.freeze().into())])?;
		}

		if let Some(multi) = txn.get(&[ColumnKey::new(object, column_id).into()])?.pop().flatten() {
			let old = EncodedCatalogRow::from(multi.bytes);
			let mut row = object_column::allocate();
			object_column::set_id(&mut row, object_column::get_id(&old));
			object_column::set_name(&mut row, name.unwrap_or(object_column::get_name(&old)));
			object_column::set_index(&mut row, index.map_or(object_column::get_index(&old), u8::from));
			txn.set(vec![(ColumnKey::new(object, column_id).into(), row.freeze().into())])?;
		}

		Ok(())
	}
}
