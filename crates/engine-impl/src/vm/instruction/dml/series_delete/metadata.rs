// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_flow::writer::series::{SeriesDeleteTally, apply_series_metadata_after_delete};
use reifydb_model::interface::catalog::series::{Series, SeriesPartitionMetadata};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_transaction_api::transaction::Transaction;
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
	let partitioned = !series.partition_by.is_empty();
	let changes = deleted
		.into_iter()
		.map(|(partition, tally)| {
			let change = move |newest: Option<SeriesPartitionMetadata>| {
				let mut metadata = newest.or_else(|| partitioned.then(SeriesPartitionMetadata::new))?;
				apply_series_metadata_after_delete(&mut metadata, &tally);
				Some(metadata)
			};
			(partition, change)
		})
		.collect();
	services.catalog.merge_series_metadata(transaction, series.id, changes)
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
