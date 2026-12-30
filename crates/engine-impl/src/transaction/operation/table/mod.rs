// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod removal;
pub(crate) mod rows;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::row::{
	bytes::EncodedBytes,
	shape::{RowShape, id::RowShapeId},
	table::{EncodedTableRow, EncodedTableRowBuilder},
	view::Row,
};
use reifydb_engine_api::lift::lifted_row;
use reifydb_model::{common::CommitVersion, interface::catalog::table::Table, internal_error, key::any::TaggedKey};
use reifydb_transaction_api::{
	interceptor::WithInterceptors,
	transaction::{Transaction, admin::AdminTransaction, command::CommandTransaction, read::Read, write::Write},
};
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber},
};

use crate::transaction::operation::table::rows::{insert_rows, remove_rows, update_rows};

pub(crate) fn decode_table_rows(
	ids: &[RowNumber],
	bytes_slice: &[EncodedBytes],
	mut stored_shape: impl FnMut(RowShapeId) -> Result<RowShape, ValueError>,
) -> Result<Vec<Row>, ValueError> {
	let mut last: Option<(RowShapeId, RowShape)> = None;
	ids.iter()
		.zip(bytes_slice)
		.map(|(id, bytes)| {
			let shape_id = EncodedTableRow::view(bytes).shape_id();
			let shape = match last.take() {
				Some((last_id, shape)) if last_id == shape_id => shape,
				_ => stored_shape(shape_id)?,
			};
			let row = lifted_row(shape.clone(), *id, bytes.clone(), CommitVersion(0), false);
			last = Some((shape_id, shape));
			Ok(row)
		})
		.collect()
}

pub(crate) fn load_stored_shape(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	table: &Table,
	shape_id: RowShapeId,
) -> Result<RowShape, ValueError> {
	catalog.get_or_load_row_shape(shape_id, txn)?
		.ok_or_else(|| internal_error!("Row shape with id {:?} not found for table {}", shape_id, table.name))
}

struct StoredShapes<'a> {
	catalog: &'a Catalog,
	table: &'a Table,
}

impl StoredShapes<'_> {
	fn load(&self, transaction: &mut Transaction<'_>, shape_id: RowShapeId) -> Result<RowShape, ValueError> {
		load_stored_shape(self.catalog, transaction, self.table, shape_id)
	}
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
	fn insert_table(
		&mut self,
		namespace: &str,
		table: &Table,
		shape: &RowShape,
		insert: TableInsert<'_>,
	) -> Result<(), ValueError>;

	fn update_table(
		&mut self,
		namespace: &str,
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
		namespace: &str,
		catalog: &Catalog,
		table: &Table,
		ids: &[RowNumber],
		partitions: &[Partition],
		displayed: &[EncodedBytes],
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError>;
}

impl TableOperations for CommandTransaction {
	fn insert_table(
		&mut self,
		namespace: &str,
		table: &Table,
		shape: &RowShape,
		insert: TableInsert<'_>,
	) -> Result<(), ValueError> {
		insert_rows(self, namespace, table, shape, insert)
	}

	fn update_table(
		&mut self,
		namespace: &str,
		table: &Table,
		ids: &[RowNumber],
		partitions: &[Partition],
		rows: &mut [EncodedTableRowBuilder],
		key_columns: &[usize],
		pres: &[EncodedBytes],
		catalog: &Catalog,
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		let shapes = StoredShapes {
			catalog,
			table,
		};
		update_rows(self, namespace, table, ids, partitions, rows, key_columns, pres, |txn, shape_id| {
			shapes.load(&mut Transaction::Command(txn), shape_id)
		})
	}

	fn remove_from_table(
		&mut self,
		namespace: &str,
		catalog: &Catalog,
		table: &Table,
		ids: &[RowNumber],
		partitions: &[Partition],
		displayed: &[EncodedBytes],
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		let shapes = StoredShapes {
			catalog,
			table,
		};
		remove_rows(self, namespace, table, ids, partitions, displayed, |txn, shape_id| {
			shapes.load(&mut Transaction::Command(txn), shape_id)
		})
	}
}

impl TableOperations for AdminTransaction {
	fn insert_table(
		&mut self,
		namespace: &str,
		table: &Table,
		shape: &RowShape,
		insert: TableInsert<'_>,
	) -> Result<(), ValueError> {
		insert_rows(self, namespace, table, shape, insert)
	}

	fn update_table(
		&mut self,
		namespace: &str,
		table: &Table,
		ids: &[RowNumber],
		partitions: &[Partition],
		rows: &mut [EncodedTableRowBuilder],
		key_columns: &[usize],
		pres: &[EncodedBytes],
		catalog: &Catalog,
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		let shapes = StoredShapes {
			catalog,
			table,
		};
		update_rows(self, namespace, table, ids, partitions, rows, key_columns, pres, |txn, shape_id| {
			shapes.load(&mut Transaction::Admin(txn), shape_id)
		})
	}

	fn remove_from_table(
		&mut self,
		namespace: &str,
		catalog: &Catalog,
		table: &Table,
		ids: &[RowNumber],
		partitions: &[Partition],
		displayed: &[EncodedBytes],
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		let shapes = StoredShapes {
			catalog,
			table,
		};
		remove_rows(self, namespace, table, ids, partitions, displayed, |txn, shape_id| {
			shapes.load(&mut Transaction::Admin(txn), shape_id)
		})
	}
}

impl TableOperations for Transaction<'_> {
	fn insert_table(
		&mut self,
		namespace: &str,
		table: &Table,
		shape: &RowShape,
		insert: TableInsert<'_>,
	) -> Result<(), ValueError> {
		match self {
			Transaction::Command(txn) => txn.insert_table(namespace, table, shape, insert),
			Transaction::Admin(txn) => txn.insert_table(namespace, table, shape, insert),
			Transaction::Test(t) => t.inner.insert_table(namespace, table, shape, insert),
			Transaction::Query(_) => panic!("Write operations not supported on Query transaction"),
		}
	}

	fn update_table(
		&mut self,
		namespace: &str,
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
				txn.update_table(namespace, table, ids, partitions, rows, key_columns, pres, catalog)
			}
			Transaction::Admin(txn) => {
				txn.update_table(namespace, table, ids, partitions, rows, key_columns, pres, catalog)
			}
			Transaction::Test(t) => t.inner.update_table(
				namespace,
				table,
				ids,
				partitions,
				rows,
				key_columns,
				pres,
				catalog,
			),
			Transaction::Query(_) => panic!("Write operations not supported on Query transaction"),
		}
	}

	fn remove_from_table(
		&mut self,
		namespace: &str,
		catalog: &Catalog,
		table: &Table,
		ids: &[RowNumber],
		partitions: &[Partition],
		displayed: &[EncodedBytes],
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		match self {
			Transaction::Command(txn) => {
				txn.remove_from_table(namespace, catalog, table, ids, partitions, displayed)
			}
			Transaction::Admin(txn) => {
				txn.remove_from_table(namespace, catalog, table, ids, partitions, displayed)
			}
			Transaction::Test(t) => {
				t.inner.remove_from_table(namespace, catalog, table, ids, partitions, displayed)
			}
			Transaction::Query(_) => panic!("Write operations not supported on Query transaction"),
		}
	}
}
