// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod rows;

use arrow_array::RecordBatch;
use reifydb_catalog::catalog::Catalog;
use reifydb_codec::row::{
	bytes::EncodedBytes,
	shape::{RowShape, fingerprint::RowShapeFingerprint},
	table::{EncodedTableRow, EncodedTableRowBuilder},
};
use reifydb_core::{
	interface::catalog::table::Table,
	internal_error,
	key::any::TaggedKey,
	value::batch::encoded::{append_rows_fitted, from_encoded_bytes},
};
use reifydb_transaction::{
	interceptor::WithInterceptors,
	transaction::{Transaction, admin::AdminTransaction, command::CommandTransaction, read::Read, write::Write},
};
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber},
};

use crate::transaction::operation::table::rows::{insert_rows, remove_rows, update_rows};

pub(crate) fn decode_table_rows(
	shape: &RowShape,
	ids: &[RowNumber],
	bytes_slice: &[EncodedBytes],
	mut stored_shape: impl FnMut(RowShapeFingerprint) -> Result<RowShape, ValueError>,
) -> Result<RecordBatch, ValueError> {
	let current = shape.fingerprint();
	if bytes_slice.iter().all(|row| EncodedTableRow::view(row).fingerprint() == current) {
		return from_encoded_bytes(shape, ids, bytes_slice);
	}
	let mut decoded = from_encoded_bytes(shape, &[], &[])?;
	let mut start = 0;
	while start < bytes_slice.len() {
		let fingerprint = EncodedTableRow::view(&bytes_slice[start]).fingerprint();
		let end = bytes_slice[start..]
			.iter()
			.position(|row| EncodedTableRow::view(row).fingerprint() != fingerprint)
			.map_or(bytes_slice.len(), |offset| start + offset);
		decoded = append_rows_fitted(
			decoded,
			&stored_shape(fingerprint)?,
			bytes_slice[start..end].iter().cloned(),
			ids[start..end].to_vec(),
		)?;
		start = end;
	}
	Ok(decoded)
}

pub(crate) fn load_stored_shape(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	table: &Table,
	fingerprint: RowShapeFingerprint,
) -> Result<RowShape, ValueError> {
	catalog.get_or_load_row_shape(fingerprint, txn)?.ok_or_else(|| {
		internal_error!("Row shape with fingerprint {:?} not found for table {}", fingerprint, table.name)
	})
}

pub struct TableInsert<'a> {
	pub ids: &'a [RowNumber],
	pub partitions: &'a [Partition],
	pub rows: &'a mut [EncodedTableRowBuilder],
	pub index: Vec<(TaggedKey, EncodedBytes)>,
	pub key_columns: &'a [usize],
}

pub(crate) trait TableDml: WithInterceptors + Write + Read {
	fn transaction(&mut self) -> Transaction<'_>;
}

impl TableDml for CommandTransaction {
	fn transaction(&mut self) -> Transaction<'_> {
		Transaction::Command(self)
	}
}

impl TableDml for AdminTransaction {
	fn transaction(&mut self) -> Transaction<'_> {
		Transaction::Admin(self)
	}
}

pub trait TableOperations {
	fn insert_table(&mut self, table: &Table, shape: &RowShape, insert: TableInsert<'_>) -> Result<(), ValueError>;

	fn update_table(
		&mut self,
		table: &Table,
		ids: &[RowNumber],
		partitions: &[Partition],
		rows: &mut [EncodedTableRowBuilder],
		key_columns: &[usize],
		pres: &[EncodedBytes],
		catalog: &Catalog,
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError>;

	fn remove_from_table(
		&mut self,
		catalog: &Catalog,
		table: &Table,
		ids: &[RowNumber],
		partitions: &[Partition],
		displayed: &[EncodedBytes],
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError>;
}

impl TableOperations for CommandTransaction {
	fn insert_table(&mut self, table: &Table, shape: &RowShape, insert: TableInsert<'_>) -> Result<(), ValueError> {
		insert_rows(self, table, shape, insert)
	}

	fn update_table(
		&mut self,
		table: &Table,
		ids: &[RowNumber],
		partitions: &[Partition],
		rows: &mut [EncodedTableRowBuilder],
		key_columns: &[usize],
		pres: &[EncodedBytes],
		catalog: &Catalog,
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		update_rows(self, table, ids, partitions, rows, key_columns, pres, |txn, fingerprint| {
			load_stored_shape(catalog, &mut Transaction::Command(txn), table, fingerprint)
		})
	}

	fn remove_from_table(
		&mut self,
		catalog: &Catalog,
		table: &Table,
		ids: &[RowNumber],
		partitions: &[Partition],
		displayed: &[EncodedBytes],
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		remove_rows(self, table, ids, partitions, displayed, |txn, fingerprint| {
			load_stored_shape(catalog, &mut Transaction::Command(txn), table, fingerprint)
		})
	}
}

impl TableOperations for AdminTransaction {
	fn insert_table(&mut self, table: &Table, shape: &RowShape, insert: TableInsert<'_>) -> Result<(), ValueError> {
		insert_rows(self, table, shape, insert)
	}

	fn update_table(
		&mut self,
		table: &Table,
		ids: &[RowNumber],
		partitions: &[Partition],
		rows: &mut [EncodedTableRowBuilder],
		key_columns: &[usize],
		pres: &[EncodedBytes],
		catalog: &Catalog,
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		update_rows(self, table, ids, partitions, rows, key_columns, pres, |txn, fingerprint| {
			load_stored_shape(catalog, &mut Transaction::Admin(txn), table, fingerprint)
		})
	}

	fn remove_from_table(
		&mut self,
		catalog: &Catalog,
		table: &Table,
		ids: &[RowNumber],
		partitions: &[Partition],
		displayed: &[EncodedBytes],
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		remove_rows(self, table, ids, partitions, displayed, |txn, fingerprint| {
			load_stored_shape(catalog, &mut Transaction::Admin(txn), table, fingerprint)
		})
	}
}

impl TableOperations for Transaction<'_> {
	fn insert_table(&mut self, table: &Table, shape: &RowShape, insert: TableInsert<'_>) -> Result<(), ValueError> {
		match self {
			Transaction::Command(txn) => txn.insert_table(table, shape, insert),
			Transaction::Admin(txn) => txn.insert_table(table, shape, insert),
			Transaction::Test(t) => t.inner.insert_table(table, shape, insert),
			Transaction::Query(_) => panic!("Write operations not supported on Query transaction"),
		}
	}

	fn update_table(
		&mut self,
		table: &Table,
		ids: &[RowNumber],
		partitions: &[Partition],
		rows: &mut [EncodedTableRowBuilder],
		key_columns: &[usize],
		pres: &[EncodedBytes],
		catalog: &Catalog,
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		match self {
			Transaction::Command(txn) => {
				txn.update_table(table, ids, partitions, rows, key_columns, pres, catalog)
			}
			Transaction::Admin(txn) => {
				txn.update_table(table, ids, partitions, rows, key_columns, pres, catalog)
			}
			Transaction::Test(t) => {
				t.inner.update_table(table, ids, partitions, rows, key_columns, pres, catalog)
			}
			Transaction::Query(_) => panic!("Write operations not supported on Query transaction"),
		}
	}

	fn remove_from_table(
		&mut self,
		catalog: &Catalog,
		table: &Table,
		ids: &[RowNumber],
		partitions: &[Partition],
		displayed: &[EncodedBytes],
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		match self {
			Transaction::Command(txn) => txn.remove_from_table(catalog, table, ids, partitions, displayed),
			Transaction::Admin(txn) => txn.remove_from_table(catalog, table, ids, partitions, displayed),
			Transaction::Test(t) => t.inner.remove_from_table(catalog, table, ids, partitions, displayed),
			Transaction::Query(_) => panic!("Write operations not supported on Query transaction"),
		}
	}
}
