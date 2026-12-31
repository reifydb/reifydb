// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::row::{bytes::EncodedBytes, shape::RowShape};
use reifydb_engine_api::lift::lifted_series_rows;
use reifydb_flow::writer::series::{SeriesInsertTally, apply_series_metadata_after_insert};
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
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, datetime::DateTime, partition::Partition, row_number::RowNumber},
};
use smallvec::smallvec;

use crate::vm::instruction::result::result_rows;

pub(crate) fn track_series_insert_flow_change(
	txn: &mut Transaction<'_>,
	series: &Series,
	shape: &RowShape,
	row_numbers: &[RowNumber],
	tags: &[Option<u8>],
	rows: &[EncodedBytes],
) {
	if rows.is_empty() {
		return;
	}
	let post = lifted_series_rows(shape, row_numbers, tags, rows, CommitVersion(0));
	let changed_at = txn.context().statement.time;
	txn.track_flow_change(Change {
		origin: ChangeOrigin::Object(ObjectId::series(series.id)),
		version: ChangeVersion::from(CommitVersion(0)),
		diffs: smallvec![Diff::insert(post)],
		changed_at,
	});
}

#[inline]
pub(crate) fn write_inserted_series_metadata(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	series: &Series,
	tallies: HashMap<Partition, SeriesInsertTally>,
	now: DateTime,
) -> Result<(), ValueError> {
	let partitioned = !series.partition_by.is_empty();
	let changes = tallies
		.into_iter()
		.map(|(partition, tally)| {
			let change = move |newest: Option<SeriesPartitionMetadata>| {
				let mut metadata = newest.or_else(|| partitioned.then(SeriesPartitionMetadata::new))?;
				apply_series_metadata_after_insert(&mut metadata, &tally, now);
				Some(metadata)
			};
			(partition, change)
		})
		.collect();
	catalog.merge_series_metadata(txn, series.id, changes)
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
