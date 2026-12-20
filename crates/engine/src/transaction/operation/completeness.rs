// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{
	catalog::Catalog,
	completeness::{Advanced, CompletenessWriter},
};
use reifydb_codec::row::{
	bytes::EncodedBytes,
	pod::EncodedPodRow,
	shape::RowShape,
	table::{EncodedTableRow, EncodedTableRowBuilder},
};
use reifydb_core::{
	interface::catalog::{
		id::{column::ColumnId, index::IndexId, object::TableId},
		key::PrimaryKey,
		object::ObjectId,
		table::Table,
	},
	internal_err, internal_error,
	key::{any::TaggedKey, catalog::index::IndexEntryKey},
	value::index::encoded::EncodedIndexKey,
};
use reifydb_runtime::context::clock::Clock;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, datetime::DateTime, row_number::RowNumber},
};

use crate::{
	partition::row_key_from_partition,
	transaction::operation::table::{TableInsert, TableOperations, load_stored_shape},
	vm::instruction::dml::primary_key::{PrimaryKeyEncoder, get_primary_key, primary_key_index},
};

pub struct CompletenessWriterImpl {
	catalog: Catalog,
	clock: Clock,
}

impl CompletenessWriterImpl {
	pub fn new(catalog: Catalog, clock: Clock) -> Self {
		Self {
			catalog,
			clock,
		}
	}
}

impl CompletenessWriter for CompletenessWriterImpl {
	fn advance(
		&self,
		tx: &mut Transaction<'_>,
		advances: &[(ObjectId, DateTime)],
	) -> Result<Vec<Advanced>, ValueError> {
		let source = CompletenessTable::load(&self.catalog, tx)?;
		let encoded = source.encode(advances)?;
		let now = self.clock.now();

		let existing = source.read_existing(tx, &encoded.entries)?;
		let stored = source.read_stored(tx, existing)?;
		let compared = source.compare(tx, advances, stored)?;
		let mut writes = compared.split(encoded, now)?;

		source.insert(tx, writes.inserts)?;
		source.update(tx, &compared, &mut writes.updates)?;
		Ok(compared.outcomes)
	}
}

struct EncodedAdvances {
	rows: Vec<EncodedTableRowBuilder>,
	index_keys: Vec<EncodedIndexKey>,
	entries: Vec<TaggedKey>,
}

struct StoredRow {
	index: usize,
	row_number: RowNumber,
	pre: Option<EncodedBytes>,
}

struct Compared {
	outcomes: Vec<Advanced>,
	update_ids: Vec<RowNumber>,
	update_pres: Vec<EncodedBytes>,
}

struct Inserts {
	rows: Vec<EncodedTableRowBuilder>,
	index_keys: Vec<EncodedIndexKey>,
}

struct Writes {
	inserts: Inserts,
	updates: Vec<EncodedTableRowBuilder>,
}

impl Compared {
	fn split(&self, encoded: EncodedAdvances, now: DateTime) -> Result<Writes, ValueError> {
		let mut inserts = Inserts {
			rows: Vec::new(),
			index_keys: Vec::new(),
		};
		let mut updates = Vec::with_capacity(self.update_ids.len());
		let mut pres = self.update_pres.iter();
		for ((mut row, index_key), outcome) in
			encoded.rows.into_iter().zip(encoded.index_keys).zip(&self.outcomes)
		{
			match outcome {
				Advanced::Inserted => {
					row.set_time(now);
					inserts.rows.push(row);
					inserts.index_keys.push(index_key);
				}
				Advanced::Forward => {
					let pre = pres.next().expect("every forward outcome recorded its stored row");
					let Some(previous) = EncodedTableRow::view(pre).time() else {
						return internal_err!(
							"stored row of system::source::completeness has no #time"
						);
					};
					row.set_time(previous);
					updates.push(row);
				}
				Advanced::Backwards(_) => {}
			}
		}
		Ok(Writes {
			inserts,
			updates,
		})
	}
}

struct CompletenessTable<'a> {
	catalog: &'a Catalog,
	table: Table,
	primary_key: PrimaryKey,
	shape: RowShape,
	encoder: PrimaryKeyEncoder,
	key_columns: Vec<usize>,
	through: usize,
	object_column: usize,
}

impl<'a> CompletenessTable<'a> {
	fn load(catalog: &'a Catalog, tx: &mut Transaction<'_>) -> Result<Self, ValueError> {
		let table = catalog.get_table(tx, TableId::SOURCE_COMPLETENESS)?;
		let Some(primary_key) = get_primary_key(catalog, tx, &table)? else {
			return internal_err!("{} has no primary key", table.name);
		};
		let shape = catalog.get_or_create_table_shape(tx, &table)?;
		let encoder = PrimaryKeyEncoder::new(&primary_key, &table)?;
		let key_columns = encoder.key_columns();
		let through = column_index(&table, ColumnId::SOURCE_COMPLETENESS_COMPLETE_THROUGH)?;
		let object_column = column_index(&table, ColumnId::SOURCE_COMPLETENESS_OBJECT_ID)?;
		let source = Self {
			catalog,
			table,
			primary_key,
			shape,
			encoder,
			key_columns,
			through,
			object_column,
		};
		Ok(source)
	}

	fn encode(&self, advances: &[(ObjectId, DateTime)]) -> Result<EncodedAdvances, ValueError> {
		let mut rows = Vec::with_capacity(advances.len());
		let mut index_keys = Vec::with_capacity(advances.len());
		let mut entries: Vec<TaggedKey> = Vec::with_capacity(advances.len());
		for (index, &(object, at)) in advances.iter().enumerate() {
			if advances[..index].iter().any(|&(seen, _)| seen == object) {
				return Err(internal_error!(
					"{} advances {:?} twice in one batch",
					self.table.name,
					object
				));
			}
			let mut row = self.shape.allocate_table();
			self.shape.set_value(&mut row, self.object_column, &Value::Uint64(object.to_u64()))?;
			self.shape.set_value(&mut row, self.through, &Value::DateTime(at))?;
			let index_key = self.encoder.encode(&self.shape, &row);
			let index_id = IndexId::primary(self.primary_key.id);
			entries.push(IndexEntryKey::new(self.table.id, index_id, index_key.clone()).into());
			index_keys.push(index_key);
			rows.push(row);
		}
		Ok(EncodedAdvances {
			rows,
			index_keys,
			entries,
		})
	}

	fn read_existing(
		&self,
		tx: &mut Transaction<'_>,
		entries: &[TaggedKey],
	) -> Result<Vec<(usize, RowNumber)>, ValueError> {
		let mut existing = Vec::new();
		for (index, indexed) in tx.get(entries)?.into_iter().enumerate() {
			let Some(indexed) = indexed else {
				continue;
			};
			let body = EncodedPodRow::view(&indexed.bytes).body();
			let bytes: [u8; 8] = body.try_into().map_err(|_| {
				internal_error!(
					"{} primary key entry holds {} bytes, not a row number",
					self.table.name,
					body.len()
				)
			})?;
			existing.push((index, RowNumber(u64::from_be_bytes(bytes))));
		}
		Ok(existing)
	}

	fn read_stored(
		&self,
		tx: &mut Transaction<'_>,
		existing: Vec<(usize, RowNumber)>,
	) -> Result<Vec<StoredRow>, ValueError> {
		if existing.is_empty() {
			return Ok(Vec::new());
		}
		let row_keys: Vec<TaggedKey> = existing
			.iter()
			.map(|&(_, row_number)| row_key_from_partition(self.table.id, None, row_number))
			.collect();
		let pres = tx.get(&row_keys)?;
		Ok(existing
			.into_iter()
			.zip(pres)
			.map(|((index, row_number), pre)| StoredRow {
				index,
				row_number,
				pre: pre.map(|pre| pre.bytes),
			})
			.collect())
	}

	fn compare(
		&self,
		tx: &mut Transaction<'_>,
		advances: &[(ObjectId, DateTime)],
		stored: Vec<StoredRow>,
	) -> Result<Compared, ValueError> {
		let mut compared = Compared {
			outcomes: vec![Advanced::Inserted; advances.len()],
			update_ids: Vec::with_capacity(stored.len()),
			update_pres: Vec::with_capacity(stored.len()),
		};
		for row in stored {
			let Some(pre) = row.pre else {
				return Err(internal_error!(
					"{} indexes row {:?} that does not exist",
					self.table.name,
					row.row_number
				));
			};
			let fingerprint = EncodedTableRow::view(&pre).fingerprint();
			let is_current = fingerprint == self.shape.fingerprint();
			let loaded: RowShape;
			let pre_shape = if is_current {
				&self.shape
			} else {
				loaded = load_stored_shape(self.catalog, tx, &self.table, fingerprint)?;
				&loaded
			};
			let previous = match pre_shape.get_value(&pre, self.through) {
				Value::DateTime(previous) => previous,
				other => {
					return Err(internal_error!(
						"{} holds {:?} as complete_through",
						self.table.name,
						other
					));
				}
			};
			let is_backwards = advances[row.index].1 < previous;
			if is_backwards {
				compared.outcomes[row.index] = Advanced::Backwards(previous);
				continue;
			}
			compared.outcomes[row.index] = Advanced::Forward;
			compared.update_ids.push(row.row_number);
			compared.update_pres.push(pre);
		}
		Ok(compared)
	}

	fn insert(&self, tx: &mut Transaction<'_>, mut inserts: Inserts) -> Result<(), ValueError> {
		if inserts.rows.is_empty() {
			return Ok(());
		}
		let ids = self.catalog.next_row_number_batch(tx, self.table.id, inserts.rows.len() as u64)?;
		tx.insert_table(
			&self.table,
			&self.shape,
			TableInsert {
				ids: &ids,
				partitions: &[],
				rows: &mut inserts.rows,
				index: primary_key_index(&self.table, &self.primary_key, inserts.index_keys, &ids),
				key_columns: &self.key_columns,
			},
		)
	}

	fn update(
		&self,
		tx: &mut Transaction<'_>,
		compared: &Compared,
		rows: &mut [EncodedTableRowBuilder],
	) -> Result<(), ValueError> {
		if compared.update_ids.is_empty() {
			return Ok(());
		}
		tx.update_table(
			&self.table,
			&compared.update_ids,
			&[],
			rows,
			&self.key_columns,
			&compared.update_pres,
			self.catalog,
		)?;
		Ok(())
	}
}

fn column_index(table: &Table, column: ColumnId) -> Result<usize, ValueError> {
	table.columns
		.iter()
		.position(|candidate| candidate.id == column)
		.ok_or_else(|| internal_error!("{} has no column {:?}", table.name, column))
}
