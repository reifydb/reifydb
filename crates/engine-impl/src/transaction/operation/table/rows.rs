// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	bytes::{EncodedBytes, RowBuilder},
	shape::{RowFamily, RowShape, id::RowShapeId},
	table::EncodedTableRowBuilder,
};
use reifydb_engine_api::lift::lifted_rows;
use reifydb_flow::writer::table::TableWriter;
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	delta::SetPre,
	error::diagnostic::index::primary_key_changed_by_hook,
	interface::{
		catalog::{object::ObjectId, table::Table},
		change::{Change, ChangeOrigin, Diff},
	},
	key::{any::TaggedKey, catalog::object::TableKey},
	partition::{PartitionError, partition_col_indices, stored_partitions_of_rows},
	row::row_shape_from_columns,
};
use reifydb_transaction_api::{
	change::{EventTimeAdvance, RowChange, TableRowInsertion},
	interceptor::{WithInterceptors, table_row::TableRowInterceptor},
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	return_error,
	value::{Value, partition::Partition, row_number::RowNumber},
};
use smallvec::smallvec;

use crate::{
	partition::row_key_from_partition,
	transaction::operation::{
		storage::DmlTransaction,
		table::{TableDml, TableInsert, decode_table_rows, removal::TableRemoval},
	},
};

struct HookedCells {
	keys: Vec<Value>,
	stored_partitions: Vec<Partition>,
}

struct TableRows<'a> {
	namespace: &'a str,
	table: &'a Table,
	shape: &'a RowShape,
	ids: &'a [RowNumber],
	partitions: &'a [Partition],
	key_columns: &'a [usize],
}

impl TableRows<'_> {
	fn run_pre_insert<T>(
		&self,
		transaction: &mut T,
		rows: &mut [EncodedTableRowBuilder],
	) -> Result<Option<HookedCells>, ValueError>
	where
		T: WithInterceptors,
	{
		let hooks = transaction.table_row_pre_insert_interceptors();
		if hooks.is_empty() {
			return Ok(None);
		}
		let cells = self.hooked_cells(rows)?;
		TableRowInterceptor::pre_insert(transaction, self.namespace, self.table, self.ids, rows)?;
		Ok(Some(cells))
	}

	fn hooked_cells(&self, rows: &[EncodedTableRowBuilder]) -> Result<HookedCells, ValueError> {
		Ok(HookedCells {
			keys: key_cells(self.shape, rows, self.key_columns),
			stored_partitions: stored_partitions(self.table, self.shape, &freeze_rows(rows))?,
		})
	}

	fn refuse_insert_hook(
		&self,
		rows: &[EncodedTableRowBuilder],
		frozen: &[EncodedBytes],
		cells: Option<HookedCells>,
	) -> Result<(), ValueError> {
		let Some(cells) = cells else {
			return Ok(());
		};
		self.refuse_moved_insert(frozen, &cells.stored_partitions)?;
		refuse_changed_keys(self.table, self.shape, rows, self.key_columns, &cells.keys)
	}

	fn refuse_moved_insert(&self, frozen: &[EncodedBytes], stored: &[Partition]) -> Result<(), ValueError> {
		if stored_partitions(self.table, self.shape, frozen)? != stored {
			return Err(PartitionError::PartitionColumnChangedByHook {
				object: ObjectId::Table(self.table.id),
			}
			.into());
		}
		Ok(())
	}

	fn store_inserted<T>(
		&self,
		transaction: &mut T,
		frozen: Vec<EncodedBytes>,
		index: Vec<(TaggedKey, EncodedBytes)>,
	) -> Result<Vec<EncodedBytes>, ValueError>
	where
		T: TableDml,
	{
		let rows: Vec<(TaggedKey, EncodedBytes)> = frozen
			.into_iter()
			.zip(self.ids)
			.enumerate()
			.map(|(row_index, (row, &row_number))| {
				let partition = self.partitions.get(row_index).cloned();
				(row_key_from_partition(self.table.id, partition, row_number), row)
			})
			.collect();
		let mut dml = DmlTransaction::over(transaction.transaction());
		Ok(TableWriter::new(&mut dml).insert(rows, index)?.written)
	}

	fn track_inserted_rows<T>(&self, transaction: &mut T, frozen: &[EncodedBytes])
	where
		T: TableDml,
	{
		let row_changes: Vec<RowChange> =
			self.ids.iter()
				.zip(frozen.iter())
				.map(|(&row_number, row)| {
					RowChange::TableInsert(TableRowInsertion {
						table_id: self.table.id,
						row_number,
						encoded: row.clone(),
					})
				})
				.collect();
		transaction.track_row_change(&row_changes);
	}

	fn track_insert_diff<T>(&self, transaction: &mut T, frozen: &[EncodedBytes])
	where
		T: TableDml,
	{
		let object = ObjectId::Table(self.table.id);
		transaction.touch_flow_object(object);
		if transaction.wants_flow_diff(object) {
			self.track_inserted_change(transaction, frozen);
		}
	}

	fn track_inserted_change<T>(&self, transaction: &mut T, frozen: &[EncodedBytes])
	where
		T: TableDml,
	{
		let changed_at = transaction.transaction().context().statement.time;
		let rows = lifted_rows(self.shape, self.ids, frozen, CommitVersion(0), false);
		transaction.track_flow_change(Change {
			origin: ChangeOrigin::Object(ObjectId::Table(self.table.id)),
			version: ChangeVersion::from(CommitVersion(0)),
			diffs: smallvec![Diff::insert(rows)],
			changed_at,
		});
	}

	fn update<T>(
		&self,
		transaction: &mut T,
		rows: &mut [EncodedTableRowBuilder],
		pres: &[EncodedBytes],
	) -> Result<Vec<EncodedBytes>, ValueError>
	where
		T: TableDml,
	{
		let keys = self.run_pre_update(transaction, rows)?;
		let posts = freeze_rows(rows);
		self.refuse_update_hook(rows, &posts, keys)?;
		let posts = self.store_updated(transaction, posts, pres)?;
		TableRowInterceptor::post_update(transaction, self.namespace, self.table, self.ids, &posts, pres)?;
		Ok(posts)
	}

	fn run_pre_update<T>(
		&self,
		transaction: &mut T,
		rows: &mut [EncodedTableRowBuilder],
	) -> Result<Option<HookedCells>, ValueError>
	where
		T: WithInterceptors,
	{
		let hooks = transaction.table_row_pre_update_interceptors();
		if hooks.is_empty() {
			return Ok(None);
		}
		let cells = self.hooked_cells(rows)?;
		TableRowInterceptor::pre_update(transaction, self.namespace, self.table, self.ids, rows)?;
		Ok(Some(cells))
	}

	fn refuse_update_hook(
		&self,
		rows: &[EncodedTableRowBuilder],
		posts: &[EncodedBytes],
		cells: Option<HookedCells>,
	) -> Result<(), ValueError> {
		let Some(cells) = cells else {
			return Ok(());
		};
		self.refuse_moved_update(posts, &cells.stored_partitions)?;
		refuse_changed_keys(self.table, self.shape, rows, self.key_columns, &cells.keys)
	}

	fn refuse_moved_update(&self, posts: &[EncodedBytes], stored: &[Partition]) -> Result<(), ValueError> {
		if stored_partitions(self.table, self.shape, posts)? != stored {
			return Err(PartitionError::ImmutablePartitionColumn {
				object: ObjectId::Table(self.table.id),
			}
			.into());
		}
		Ok(())
	}

	fn store_updated<T>(
		&self,
		transaction: &mut T,
		posts: Vec<EncodedBytes>,
		pres: &[EncodedBytes],
	) -> Result<Vec<EncodedBytes>, ValueError>
	where
		T: TableDml,
	{
		let keys = row_keys(self.table, self.ids, self.partitions);
		let entries = update_entries(keys, posts, pres);
		write_updates(transaction, entries)
	}

	fn track_update_diff<T, S>(
		&self,
		transaction: &mut T,
		versions: RowVersions<'_>,
		mut stored_shape: S,
	) -> Result<(), ValueError>
	where
		T: TableDml,
		S: FnMut(&mut T, RowShapeId) -> Result<RowShape, ValueError>,
	{
		let object = ObjectId::Table(self.table.id);
		transaction.touch_flow_object(object);
		if transaction.wants_flow_diff(object) {
			let changed_at = transaction.transaction().context().statement.time;
			let pres = decode_table_rows(self.ids, versions.pres, |shape_id| {
				stored_shape(transaction, shape_id)
			})?;
			let posts = lifted_rows(self.shape, self.ids, versions.posts, CommitVersion(0), false);
			transaction.track_flow_change(Change {
				origin: ChangeOrigin::Object(object),
				version: ChangeVersion::from(CommitVersion(0)),
				diffs: smallvec![Diff::update(pres, posts)],
				changed_at,
			});
		}
		Ok(())
	}
}

struct RowVersions<'a> {
	pres: &'a [EncodedBytes],
	posts: &'a [EncodedBytes],
}

pub(crate) fn insert_rows<T: TableDml>(
	txn: &mut T,
	namespace: &str,
	table: &Table,
	shape: &RowShape,
	insert: TableInsert<'_>,
) -> Result<(), ValueError> {
	let TableInsert {
		ids,
		partitions,
		rows,
		index,
		key_columns,
	} = insert;
	assert_eq!(ids.len(), rows.len(), "ids/rows length mismatch");
	assert!(
		if table.partition_by.is_empty() {
			partitions.is_empty()
		} else {
			partitions.len() == ids.len()
		},
		"a partitioned table needs one partition per row, an unpartitioned table none"
	);
	if ids.is_empty() {
		return Ok(());
	}
	txn.transaction().mark_read(&TableKey::new(table.id).into())?;

	let target = TableRows {
		namespace,
		table,
		shape,
		ids,
		partitions,
		key_columns,
	};
	let keys = target.run_pre_insert(txn, rows)?;
	let frozen = freeze_rows(rows);
	target.refuse_insert_hook(rows, &frozen, keys)?;
	let frozen = target.store_inserted(txn, frozen, index)?;

	TableRowInterceptor::post_insert(txn, namespace, table, ids, &frozen)?;
	target.track_inserted_rows(txn, &frozen);
	track_event_time(txn, table, shape, &frozen);
	target.track_insert_diff(txn, &frozen);
	Ok(())
}

fn track_event_time<T: TableDml>(txn: &mut T, table: &Table, shape: &RowShape, rows: &[EncodedBytes]) {
	if let Some(advance) = EventTimeAdvance::of(ObjectId::Table(table.id), &table.time, shape, rows) {
		txn.track_row_change(&[RowChange::EventTime(advance)]);
	}
}

fn freeze_rows(rows: &[EncodedTableRowBuilder]) -> Vec<EncodedBytes> {
	rows.iter().map(|row| row.clone().freeze_bytes()).collect()
}

fn key_cells(shape: &RowShape, rows: &[EncodedTableRowBuilder], key_columns: &[usize]) -> Vec<Value> {
	rows.iter().flat_map(|row| key_columns.iter().map(|&index| shape.get_value(row, index))).collect()
}

fn refuse_changed_keys(
	table: &Table,
	shape: &RowShape,
	rows: &[EncodedTableRowBuilder],
	key_columns: &[usize],
	keys: &[Value],
) -> Result<(), ValueError> {
	let cells = key_cells(shape, rows, key_columns);
	refuse_changed_cells(table, key_columns, &cells, keys)
}

fn refuse_changed_cells(
	table: &Table,
	key_columns: &[usize],
	cells: &[Value],
	keys: &[Value],
) -> Result<(), ValueError> {
	if cells != keys {
		let key_columns = key_columns.iter().map(|&index| table.columns[index].name.clone()).collect();
		return_error!(primary_key_changed_by_hook(Fragment::None, table.name.clone(), key_columns));
	}
	Ok(())
}

fn stored_partitions(table: &Table, shape: &RowShape, rows: &[EncodedBytes]) -> Result<Vec<Partition>, ValueError> {
	stored_partitions_of_rows(shape, &partition_col_indices(&table.columns, &table.partition_by), rows)
}

pub(crate) fn row_keys(table: &Table, ids: &[RowNumber], partitions: &[Partition]) -> Vec<TaggedKey> {
	ids.iter()
		.enumerate()
		.map(|(index, &row_number)| {
			row_key_from_partition(table.id, partitions.get(index).cloned(), row_number)
		})
		.collect()
}

fn update_entries(
	keys: Vec<TaggedKey>,
	posts: Vec<EncodedBytes>,
	pres: &[EncodedBytes],
) -> Vec<(TaggedKey, EncodedBytes, SetPre)> {
	keys.into_iter()
		.zip(posts)
		.zip(pres)
		.map(|((key, post), pre)| (key, post, SetPre::Present(pre.clone())))
		.collect()
}

fn write_updates<T>(
	transaction: &mut T,
	entries: Vec<(TaggedKey, EncodedBytes, SetPre)>,
) -> Result<Vec<EncodedBytes>, ValueError>
where
	T: TableDml,
{
	let mut dml = DmlTransaction::over(transaction.transaction());
	Ok(TableWriter::new(&mut dml).update(entries)?.written)
}

pub(crate) fn update_rows<T: TableDml>(
	txn: &mut T,
	namespace: &str,
	table: &Table,
	ids: &[RowNumber],
	partitions: &[Partition],
	rows: &mut [EncodedTableRowBuilder],
	key_columns: &[usize],
	pres: &[EncodedBytes],
	stored_shape: impl FnMut(&mut T, RowShapeId) -> Result<RowShape, ValueError>,
) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
	assert_eq!(ids.len(), rows.len(), "ids/rows length mismatch");
	assert_eq!(ids.len(), pres.len(), "ids/pres length mismatch");
	if ids.is_empty() {
		return Ok(Vec::new());
	}
	txn.transaction().mark_read(&TableKey::new(table.id).into())?;

	let shape = row_shape_from_columns(RowFamily::Table, &table.columns);
	let target = TableRows {
		namespace,
		table,
		shape: &shape,
		ids,
		partitions,
		key_columns,
	};
	let posts = target.update(txn, rows, pres)?;
	track_event_time(txn, table, &shape, &posts);
	let versions = RowVersions {
		pres,
		posts: &posts,
	};
	target.track_update_diff(txn, versions, stored_shape)?;

	Ok(ids.iter().copied().zip(posts).collect())
}

pub(crate) fn remove_rows<T: TableDml>(
	txn: &mut T,
	namespace: &str,
	table: &Table,
	ids: &[RowNumber],
	partitions: &[Partition],
	displayed: &[EncodedBytes],
	stored_shape: impl FnMut(&mut T, RowShapeId) -> Result<RowShape, ValueError>,
) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
	assert_eq!(ids.len(), displayed.len(), "ids/displayed length mismatch");
	if ids.is_empty() {
		return Ok(Vec::new());
	}
	txn.transaction().mark_read(&TableKey::new(table.id).into())?;

	let removal = TableRemoval {
		namespace,
		table,
		ids,
		partitions,
		displayed,
	};
	removal.remove(txn)?;
	removal.track_remove_diff(txn, stored_shape)?;

	Ok(ids.iter().copied().zip(displayed.iter().cloned()).collect())
}
