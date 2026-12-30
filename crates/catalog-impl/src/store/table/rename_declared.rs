// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		partition::{PartitionColumn, encode_partition_by},
		table::Table,
	},
	key::catalog::object::TableKey,
	return_internal_error,
};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::{table::shape::table, time_source::write_time_source},
};

impl CatalogStore {
	pub(crate) fn rename_declared_column(
		txn: &mut AdminTransaction,
		declared: &Table,
		old_name: &str,
		new_name: &str,
	) -> Result<(), ValueError> {
		let is_partition = declared.partition_by.iter().any(|column| column.name == old_name);
		let is_time = declared.time.ts() == Some(old_name);
		if !is_partition && !is_time {
			return Ok(());
		}
		let Some(multi) = txn.get(&[TableKey::new(declared.id).into()])?.pop().flatten() else {
			return_internal_error!("Table {} not found when renaming its column", declared.name);
		};
		let old = EncodedCatalogRow::from(multi.bytes);
		let partition_by: Vec<PartitionColumn> = declared
			.partition_by
			.iter()
			.map(|column| PartitionColumn {
				name: renamed(&column.name, old_name, new_name),
				mode: column.mode,
			})
			.collect();
		let time = match &declared.time {
			TimeSource::Event {
				ts,
			} => TimeSource::Event {
				ts: renamed(ts, old_name, new_name),
			},
			TimeSource::Processing => TimeSource::Processing,
		};

		let mut row = table::allocate();
		table::set_id(&mut row, table::get_id(&old));
		table::set_namespace(&mut row, table::get_namespace(&old));
		table::set_name(&mut row, table::get_name(&old));
		table::set_primary_key(&mut row, table::get_primary_key(&old));
		table::set_partition_by(&mut row, encode_partition_by(&partition_by));
		write_time_source(&table::SHAPE, &mut row, table::TIME_DOMAIN, table::TS, &time);
		table::set_row_shape(&mut row, table::get_row_shape(&old));
		txn.set(vec![(TableKey::new(declared.id).into(), row.freeze().into())])
	}
}

fn renamed(name: &str, old_name: &str, new_name: &str) -> String {
	match name == old_name {
		true => new_name.to_string(),
		false => name.to_string(),
	}
}
