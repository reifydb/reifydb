// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{catalog::EncodedCatalogRowBuilder, pod::EncodedPodRow};
use reifydb_model::{
	interface::catalog::{
		column_block::{ColumnBlock, ColumnBlockSource, ColumnStats},
		id::{column::ColumnBlockId, object::NamespaceId},
	},
	key::column::{ColumnBlockKey, SeriesColumnBlockKey},
};
use reifydb_transaction::transaction::admin::AdminTransaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, blob::Blob, datetime::DateTime, partition::Partition},
};

use crate::{
	CatalogStore,
	store::{
		column_block::shape::{column_block, serialize_column_stats, serialize_partition_values},
		sequence::system::SystemSequence,
	},
};

#[derive(Debug, Clone)]
pub struct ColumnBlockToCreate {
	pub namespace: NamespaceId,
	pub source: ColumnBlockSource,
	pub row_count: u64,
	pub partition_values: Vec<Value>,
	pub newest_time: DateTime,
	pub stats: Vec<ColumnStats>,
}

impl CatalogStore {
	pub(crate) fn create_column_block(
		txn: &mut AdminTransaction,
		to_create: ColumnBlockToCreate,
	) -> Result<ColumnBlock, ValueError> {
		let id = SystemSequence::next_column_block_id(txn)?;
		Self::store_column_block(txn, id, &to_create)?;
		Self::link_column_block(txn, id, &to_create.source)?;

		Ok(ColumnBlock {
			id,
			namespace: to_create.namespace,
			source: to_create.source,
			row_count: to_create.row_count,
			partition_values: to_create.partition_values,
			newest_time: to_create.newest_time,
			stats: to_create.stats,
		})
	}

	pub(crate) fn store_column_block(
		txn: &mut AdminTransaction,
		id: ColumnBlockId,
		to_create: &ColumnBlockToCreate,
	) -> Result<(), ValueError> {
		let mut row = column_block::allocate();
		column_block::set_id(&mut row, u64::from(id));
		column_block::set_namespace(&mut row, u64::from(to_create.namespace));
		column_block::set_kind(&mut row, to_create.source.kind() as u8);

		match &to_create.source {
			ColumnBlockSource::Series {
				series_id,
				partition,
				start,
				end,
			} => {
				column_block::set_source_id(&mut row, series_id.number());
				column_block::set_source_durability(&mut row, series_id.durability().to_u8());
				column_block::set_start(&mut row, *start);
				column_block::set_end(&mut row, *end);
				set_partition(&mut row, partition.clone());
			}
		}

		column_block::set_row_count(&mut row, to_create.row_count);
		column_block::set_partition_values(&mut row, &serialize_partition_values(&to_create.partition_values));
		column_block::set_newest_time(&mut row, to_create.newest_time);
		column_block::set_stats(&mut row, &serialize_column_stats(&to_create.stats));

		txn.set(vec![(ColumnBlockKey::new(id).into(), row.freeze().into())])?;
		Ok(())
	}

	pub(crate) fn link_column_block(
		txn: &mut AdminTransaction,
		id: ColumnBlockId,
		source: &ColumnBlockSource,
	) -> Result<(), ValueError> {
		let row = EncodedPodRow::new(&u64::from(id).to_be_bytes());

		match source {
			ColumnBlockSource::Series {
				series_id,
				partition,
				..
			} => {
				txn.set(vec![(
					SeriesColumnBlockKey::new(
						*series_id,
						partition.clone().unwrap_or_default(),
						id,
					)
					.into(),
					row.into_bytes(),
				)])?;
			}
		}

		Ok(())
	}
}

fn set_partition(row: &mut EncodedCatalogRowBuilder, partition: Option<Partition>) {
	match partition {
		Some(partition) => {
			assert!(
				!partition.is_empty(),
				"a column block partition must hold a value, otherwise it reads back as none"
			);
			column_block::set_partition(row, &Blob::from(partition.as_bytes().to_vec()));
		}
		None => column_block::set_partition(row, &Blob::from(Vec::new())),
	}
}

#[cfg(test)]
pub mod tests;
