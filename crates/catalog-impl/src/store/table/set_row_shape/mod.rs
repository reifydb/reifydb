// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{catalog::EncodedCatalogRow, shape::id::RowShapeId};
use reifydb_model::{interface::catalog::id::object::TableId, key::catalog::object::TableKey, return_internal_error};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::table::shape::table};

impl CatalogStore {
	pub(crate) fn set_table_row_shape(
		txn: &mut AdminTransaction,
		table_id: TableId,
		row_shape: RowShapeId,
	) -> Result<(), ValueError> {
		let multi = match txn.get(&[TableKey::new(table_id).into()])?.pop().flatten() {
			Some(v) => v,
			None => return_internal_error!(format!(
				"Table with ID {} not found when setting its row shape. This indicates a critical catalog inconsistency.",
				table_id.number()
			)),
		};

		let mut updated_row = EncodedCatalogRow::from(multi.bytes.clone()).thaw();
		table::set_row_shape(&mut updated_row, row_shape.0);

		txn.set(vec![(TableKey::new(table_id).into(), updated_row.freeze().into())])?;

		Ok(())
	}
}
