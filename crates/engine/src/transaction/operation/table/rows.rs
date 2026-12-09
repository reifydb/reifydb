// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	bytes::{EncodedBytes, RowBuilder},
	shape::{RowFamily, RowShape, fingerprint::RowShapeFingerprint},
	table::EncodedTableRowBuilder,
};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	delta::SetPre,
	error::diagnostic::index::primary_key_changed_by_hook,
	interface::{
		catalog::{object::ObjectId, table::Table},
		change::{Change, ChangeOrigin, Diff},
	},
	key::any::TaggedKey,
	partition::{PartitionError, partition_col_indices, partitions_of_rows},
	row::row_shape_from_columns,
};
use reifydb_flow::writer::table::TableWriter;
use reifydb_transaction::{
	change::{RowChange, TableRowInsertion},
	interceptor::{WithInterceptors, table_row::TableRowInterceptor},
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	return_error,
	value::{Value, datetime::DateTime, partition::Partition, row_number::RowNumber},
};
use smallvec::smallvec;

use crate::{
	lift::lifted_rows,
	partition::row_key_from_partition,
	transaction::operation::{
		storage::DmlTransaction,
		table::{TableDml, TableInsert, decode_table_rows},
	},
};

fn build_table_insert_change(
	table: &Table,
	shape: &RowShape,
	ids: &[RowNumber],
	bytes_slice: &[EncodedBytes],
	changed_at: DateTime,
) -> Result<Change, ValueError> {
	Ok(Change {
		origin: ChangeOrigin::Object(ObjectId::Table(table.id)),
		version: ChangeVersion::from(CommitVersion(0)),
		diffs: smallvec![Diff::insert(lifted_rows(shape, ids, bytes_slice, CommitVersion(0), false))],
		changed_at,
	})
}

fn build_table_update_change(
	table: &Table,
	shape: &RowShape,
	ids: &[RowNumber],
	pres: &[EncodedBytes],
	posts: &[EncodedBytes],
	stored_shape: impl FnMut(RowShapeFingerprint) -> Result<RowShape, ValueError>,
	changed_at: DateTime,
) -> Result<Change, ValueError> {
	Ok(Change {
		origin: ChangeOrigin::Object(ObjectId::Table(table.id)),
		version: ChangeVersion::from(CommitVersion(0)),
		diffs: smallvec![Diff::update(
			decode_table_rows(shape, ids, pres, stored_shape)?,
			lifted_rows(shape, ids, posts, CommitVersion(0), false),
		)],
		changed_at,
	})
}

fn build_table_remove_change(
	table: &Table,
	shape: &RowShape,
	ids: &[RowNumber],
	bytes_slice: &[EncodedBytes],
	stored_shape: impl FnMut(RowShapeFingerprint) -> Result<RowShape, ValueError>,
	changed_at: DateTime,
) -> Result<Change, ValueError> {
	Ok(Change {
		origin: ChangeOrigin::Object(ObjectId::Table(table.id)),
		version: ChangeVersion::from(CommitVersion(0)),
		diffs: smallvec![Diff::remove(decode_table_rows(shape, ids, bytes_slice, stored_shape)?)],
		changed_at,
	})
}

pub(crate) fn insert_rows<T: TableDml>(
	txn: &mut T,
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

	let hooked = !txn.table_row_pre_insert_interceptors().is_empty();
	let keys = if hooked {
		let keys = key_cells(shape, rows, key_columns);
		TableRowInterceptor::pre_insert(txn, table, ids, rows)?;
		Some(keys)
	} else {
		None
	};

	let frozen: Vec<EncodedBytes> = rows.iter().map(|row| row.clone().freeze_bytes()).collect();

	if let Some(keys) = keys {
		if moved_partitions(table, shape, partitions, &frozen)? {
			return Err(PartitionError::PartitionColumnChangedByHook {
				object: ObjectId::Table(table.id),
			}
			.into());
		}
		refuse_changed_keys(table, shape, rows, key_columns, &keys)?;
	}

	let rows: Vec<(TaggedKey, EncodedBytes)> = frozen
		.into_iter()
		.zip(ids)
		.enumerate()
		.map(|(row_index, (row, &row_number))| {
			(row_key_from_partition(table.id, partitions.get(row_index).copied(), row_number), row)
		})
		.collect();
	let frozen = TableWriter::new(&mut DmlTransaction::over(txn.transaction())).insert(rows, index)?.written;

	TableRowInterceptor::post_insert(txn, table, ids, &frozen)?;

	let row_changes: Vec<RowChange> = ids
		.iter()
		.zip(frozen.iter())
		.map(|(&row_number, row)| {
			RowChange::TableInsert(TableRowInsertion {
				table_id: table.id,
				row_number,
				encoded: row.clone(),
			})
		})
		.collect();
	txn.track_row_change(&row_changes);

	let object = ObjectId::Table(table.id);
	txn.touch_flow_object(object);
	if txn.wants_flow_diff(object) {
		let changed_at = txn.transaction().context().statement.time;
		txn.track_flow_change(build_table_insert_change(table, shape, ids, &frozen, changed_at)?);
	}

	Ok(())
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
	if key_cells(shape, rows, key_columns) != keys {
		let key_columns = key_columns.iter().map(|&index| table.columns[index].name.clone()).collect();
		return_error!(primary_key_changed_by_hook(Fragment::None, table.name.clone(), key_columns));
	}
	Ok(())
}

fn moved_partitions(
	table: &Table,
	shape: &RowShape,
	partitions: &[Partition],
	rows: &[EncodedBytes],
) -> Result<bool, ValueError> {
	let indices = partition_col_indices(&table.columns, &table.partition_by);
	Ok(!indices.is_empty() && partitions_of_rows(shape, &indices, rows)? != partitions)
}

fn updated_rows<T: WithInterceptors>(
	txn: &mut T,
	table: &Table,
	shape: &RowShape,
	ids: &[RowNumber],
	partitions: &[Partition],
	rows: &mut [EncodedTableRowBuilder],
	key_columns: &[usize],
) -> Result<Vec<EncodedBytes>, ValueError> {
	if txn.table_row_pre_update_interceptors().is_empty() {
		return Ok(rows.iter().map(|row| row.clone().freeze_bytes()).collect());
	}
	let keys = key_cells(shape, rows, key_columns);
	TableRowInterceptor::pre_update(txn, table, ids, rows)?;
	let posts: Vec<EncodedBytes> = rows.iter().map(|row| row.clone().freeze_bytes()).collect();
	if moved_partitions(table, shape, partitions, &posts)? {
		return Err(PartitionError::ImmutablePartitionColumn {
			object: ObjectId::Table(table.id),
		}
		.into());
	}
	refuse_changed_keys(table, shape, rows, key_columns, &keys)?;
	Ok(posts)
}

pub(crate) fn update_rows<T: TableDml>(
	txn: &mut T,
	table: &Table,
	ids: &[RowNumber],
	partitions: &[Partition],
	rows: &mut [EncodedTableRowBuilder],
	key_columns: &[usize],
	pres: &[EncodedBytes],
	mut stored_shape: impl FnMut(&mut T, RowShapeFingerprint) -> Result<RowShape, ValueError>,
) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
	assert_eq!(ids.len(), rows.len(), "ids/rows length mismatch");
	assert_eq!(ids.len(), pres.len(), "ids/pres length mismatch");
	if ids.is_empty() {
		return Ok(Vec::new());
	}

	let shape = row_shape_from_columns(RowFamily::Table, &table.columns);
	let posts = updated_rows(txn, table, &shape, ids, partitions, rows, key_columns)?;

	let keys: Vec<TaggedKey> = ids
		.iter()
		.enumerate()
		.map(|(idx, &row_number)| row_key_from_partition(table.id, partitions.get(idx).copied(), row_number))
		.collect();
	let known: Vec<SetPre> = txn
		.get_committed(&keys)?
		.into_iter()
		.map(|committed| committed.map_or(SetPre::Unknown, |row| SetPre::Present(row.bytes)))
		.collect();
	let posts = TableWriter::new(&mut DmlTransaction::over(txn.transaction()))
		.update(keys.into_iter().zip(posts).zip(known).map(|((key, post), pre)| (key, post, pre)).collect())?
		.written;

	TableRowInterceptor::post_update(txn, table, ids, &posts, pres)?;

	let object = ObjectId::Table(table.id);
	txn.touch_flow_object(object);
	if txn.wants_flow_diff(object) {
		let changed_at = txn.transaction().context().statement.time;
		let change = build_table_update_change(
			table,
			&shape,
			ids,
			pres,
			&posts,
			|fingerprint| stored_shape(txn, fingerprint),
			changed_at,
		)?;
		txn.track_flow_change(change);
	}

	Ok(ids.iter().copied().zip(posts).collect())
}

pub(crate) fn remove_rows<T: TableDml>(
	txn: &mut T,
	table: &Table,
	ids: &[RowNumber],
	partitions: &[Partition],
	displayed: &[EncodedBytes],
	mut stored_shape: impl FnMut(&mut T, RowShapeFingerprint) -> Result<RowShape, ValueError>,
) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
	assert_eq!(ids.len(), displayed.len(), "ids/displayed length mismatch");
	if ids.is_empty() {
		return Ok(Vec::new());
	}

	let keys: Vec<TaggedKey> = ids
		.iter()
		.enumerate()
		.map(|(idx, &row_number)| row_key_from_partition(table.id, partitions.get(idx).copied(), row_number))
		.collect();
	let committed: Vec<Option<EncodedBytes>> =
		txn.get_committed(&keys)?.into_iter().map(|row| row.map(|v| v.bytes)).collect();
	let pre_for_commit_log_bytes_vec: Vec<EncodedBytes> = committed
		.iter()
		.zip(displayed)
		.map(|(committed, displayed)| committed.clone().unwrap_or_else(|| displayed.clone()))
		.collect();

	TableRowInterceptor::pre_delete(txn, table, ids)?;

	let replaced = TableWriter::new(&mut DmlTransaction::over(txn.transaction()))
		.delete(keys.into_iter().zip(pre_for_commit_log_bytes_vec).collect())?
		.replaced;

	TableRowInterceptor::post_delete(txn, table, ids, &replaced)?;

	let object = ObjectId::Table(table.id);
	txn.touch_flow_object(object);
	if txn.wants_flow_diff(object) {
		let shape = row_shape_from_columns(RowFamily::Table, &table.columns);
		let changed_at = txn.transaction().context().statement.time;
		let change = build_table_remove_change(
			table,
			&shape,
			ids,
			displayed,
			|fingerprint| stored_shape(txn, fingerprint),
			changed_at,
		)?;
		txn.track_flow_change(change);
	}

	Ok(ids.iter().copied().zip(displayed.iter().cloned()).collect())
}
