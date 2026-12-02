// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::catalog::{column_block::ColumnBlockSource, id::column::ColumnBlockId},
	key::column::{ColumnBlockKey, SeriesColumnBlockKey, TableColumnBlockKey},
};
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_column_block(txn: &mut AdminTransaction, id: ColumnBlockId) -> Result<(), ValueError> {
		if let Some(block) = Self::find_column_block(&mut Transaction::Admin(&mut *txn), id)? {
			match block.source {
				ColumnBlockSource::Table {
					table_id,
					..
				} => {
					txn.remove(vec![(TableColumnBlockKey::new(table_id, id).into(), None)])?;
				}
				ColumnBlockSource::Series {
					series_id,
					partition,
					..
				} => {
					txn.remove(vec![(
						SeriesColumnBlockKey::new(series_id, partition.unwrap_or_default(), id)
							.into(),
						None,
					)])?;
				}
			}
		}

		txn.remove(vec![(ColumnBlockKey::new(id).into(), None)])?;
		Ok(())
	}
}

#[cfg(test)]
pub mod tests;
