// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	bytes::EncodedBytes,
	shape::{RowFamily, RowShape, fingerprint::RowShapeFingerprint},
};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::{object::ObjectId, table::Table},
		change::{Change, ChangeOrigin, Diff},
	},
	key::any::TaggedKey,
	row::row_shape_from_columns,
};
use reifydb_flow::writer::table::TableWriter;
use reifydb_transaction::interceptor::table_row::TableRowInterceptor;
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber},
};
use smallvec::smallvec;

use crate::transaction::operation::{
	storage::DmlTransaction,
	table::{TableDml, decode_table_rows, rows},
};

pub(crate) struct TableRemoval<'a> {
	pub(crate) table: &'a Table,
	pub(crate) ids: &'a [RowNumber],
	pub(crate) partitions: &'a [Partition],
	pub(crate) displayed: &'a [EncodedBytes],
}

impl TableRemoval<'_> {
	pub(crate) fn remove<T>(&self, transaction: &mut T) -> Result<(), ValueError>
	where
		T: TableDml,
	{
		let keys = rows::row_keys(self.table, self.ids, self.partitions);
		let removed = self.read_removed(transaction, &keys)?;
		TableRowInterceptor::pre_delete(transaction, self.table, self.ids)?;
		let replaced = delete_rows(transaction, keys, removed)?;
		TableRowInterceptor::post_delete(transaction, self.table, self.ids, &replaced)
	}

	fn read_removed<T>(&self, transaction: &mut T, keys: &[TaggedKey]) -> Result<Vec<EncodedBytes>, ValueError>
	where
		T: TableDml,
	{
		let committed: Vec<Option<EncodedBytes>> =
			transaction.get_committed(keys)?.into_iter().map(|row| row.map(|row| row.bytes)).collect();
		Ok(committed
			.iter()
			.zip(self.displayed)
			.map(|(committed, displayed)| committed.clone().unwrap_or_else(|| displayed.clone()))
			.collect())
	}

	pub(crate) fn track_remove_diff<T, S>(&self, transaction: &mut T, mut stored_shape: S) -> Result<(), ValueError>
	where
		T: TableDml,
		S: FnMut(&mut T, RowShapeFingerprint) -> Result<RowShape, ValueError>,
	{
		let object = ObjectId::Table(self.table.id);
		transaction.touch_flow_object(object);
		if transaction.wants_flow_diff(object) {
			let shape = row_shape_from_columns(RowFamily::Table, &self.table.columns);
			let changed_at = transaction.transaction().context().statement.time;
			let removed = decode_table_rows(&shape, self.ids, self.displayed, |fingerprint| {
				stored_shape(transaction, fingerprint)
			})?;
			transaction.track_flow_change(Change {
				origin: ChangeOrigin::Object(object),
				version: ChangeVersion::from(CommitVersion(0)),
				diffs: smallvec![Diff::remove(removed)],
				changed_at,
			});
		}
		Ok(())
	}
}

fn delete_rows<T>(
	transaction: &mut T,
	keys: Vec<TaggedKey>,
	removed: Vec<EncodedBytes>,
) -> Result<Vec<EncodedBytes>, ValueError>
where
	T: TableDml,
{
	let mut dml = DmlTransaction::over(transaction.transaction());
	Ok(TableWriter::new(&mut dml).delete(keys.into_iter().zip(removed).collect())?.replaced)
}
