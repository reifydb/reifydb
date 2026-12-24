// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::row::{bytes::EncodedBytes, shape::RowShape};
use reifydb_flow::writer::series::update_series_metadata_for_insert;
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::{
			object::ObjectId,
			series::{Series, SeriesPartitionMetadata},
		},
		change::{Change, ChangeOrigin, Diff},
	},
};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_transaction::{error::TransactionError, transaction::Transaction};
use reifydb_value::{
	error::ValueError,
	value::{Value, datetime::DateTime, partition::Partition, row_number::RowNumber},
};
use smallvec::smallvec;

use crate::{lift::lifted_rows, vm::instruction::result::result_rows};

pub(crate) fn track_series_insert_flow_change(
	txn: &mut Transaction<'_>,
	series: &Series,
	shape: &RowShape,
	row_numbers: &[RowNumber],
	rows: &[EncodedBytes],
) {
	if rows.is_empty() {
		return;
	}
	let post = lifted_rows(shape, row_numbers, rows, CommitVersion(0), true);
	let changed_at = txn.context().statement.time;
	txn.track_flow_change(Change {
		origin: ChangeOrigin::Object(ObjectId::series(series.id)),
		version: ChangeVersion::from(CommitVersion(0)),
		diffs: smallvec![Diff::insert(post)],
		changed_at,
	});
}

#[inline]
#[allow(clippy::too_many_arguments)]
pub(crate) fn write_inserted_series_metadata(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	series: &Series,
	partitions: Vec<(Partition, SeriesPartitionMetadata, Vec<u64>)>,
	now: DateTime,
	refuse_moved_counter: bool,
) -> Result<(), ValueError> {
	let updates: Vec<_> = partitions
		.into_iter()
		.map(|(partition, mut metadata, keys)| {
			metadata.last_write_at = now;
			let numbered_from = metadata.sequence_counter - keys.len() as u64;
			let change = move |latest: &mut SeriesPartitionMetadata| -> Result<(), ValueError> {
				if refuse_moved_counter && latest.sequence_counter != numbered_from {
					return Err(TransactionError::Conflict.into());
				}
				for &key in &keys {
					latest.sequence_counter += 1;
					update_series_metadata_for_insert(latest, key);
				}
				latest.last_write_at = now;
				Ok(())
			};
			(partition, metadata, change)
		})
		.collect();
	catalog.update_series_metadata_rebased_txn(txn, series.id, updates)
}

#[inline]
pub(crate) fn insert_series_result(namespace: &str, series: &str, inserted: u64) -> Result<Variable, ValueError> {
	result_rows(
		&["namespace", "series", "inserted"],
		vec![vec![
			Value::Utf8(namespace.to_string()),
			Value::Utf8(series.to_string()),
			Value::Uint64(inserted),
		]],
	)
}
