// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{column_block::ColumnBlockSource, id::column::ColumnBlockId},
	key::column::{ColumnBlockKey, SeriesColumnBlockKey},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_column_block(txn: &mut AdminTransaction, id: ColumnBlockId) -> Result<(), ValueError> {
		if let Some(block) = Self::find_column_block(&mut Transaction::Admin(&mut *txn), id)? {
			let ColumnBlockSource::Series {
				series_id,
				partition,
				..
			} = block.source;
			txn.remove(vec![(
				SeriesColumnBlockKey::new(series_id, partition.unwrap_or_default(), id).into(),
				None,
			)])?;
		}

		txn.remove(vec![(ColumnBlockKey::new(id).into(), None)])?;
		Ok(())
	}
}

#[cfg(test)]
pub mod tests;
