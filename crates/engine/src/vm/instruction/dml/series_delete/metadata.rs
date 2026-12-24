// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_flow::writer::series::{SeriesDeleteTally, apply_series_metadata_after_delete};
use reifydb_model::interface::catalog::series::{Series, SeriesPartitionMetadata};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, partition::Partition},
};

use crate::vm::{
	instruction::{dml::context::SeriesTarget, result::result_rows},
	services::Services,
};

pub(crate) fn write_deleted_metadata(
	services: &Services,
	transaction: &mut Transaction<'_>,
	series: &Series,
	deleted: HashMap<Partition, SeriesDeleteTally>,
) -> Result<(), ValueError> {
	let (partitions, tallies): (Vec<Partition>, Vec<SeriesDeleteTally>) = deleted.into_iter().unzip();
	let found = services.catalog.find_series_metadata(transaction, series.id, &partitions)?;
	let updates: Vec<_> = partitions
		.into_iter()
		.zip(tallies)
		.zip(found)
		.filter_map(|((partition, tally), metadata)| {
			let mut metadata = metadata?;
			apply_series_metadata_after_delete(&mut metadata, &tally);
			let change = move |latest: &mut SeriesPartitionMetadata| -> Result<(), ValueError> {
				apply_series_metadata_after_delete(latest, &tally);
				Ok(())
			};
			Some((partition, metadata, change))
		})
		.collect();
	services.catalog.update_series_metadata_rebased_txn(transaction, series.id, updates)
}

#[inline]
pub(crate) fn delete_series_result(target: &SeriesTarget<'_>, deleted: u64) -> Result<Variable, ValueError> {
	result_rows(
		&["namespace", "series", "deleted"],
		vec![vec![
			Value::Utf8(target.namespace.name().to_string()),
			Value::Utf8(target.series.name.to_string()),
			Value::Uint64(deleted),
		]],
	)
}
