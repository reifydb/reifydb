// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet, hash_map::Entry};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::row::{
	bytes::{EncodedBytes, read_shape_id},
	pod::EncodedPodRow,
	shape::{RowShape, id::RowShapeId},
	table::EncodedTableRowBuilder,
};
use reifydb_model::{
	error::{CoreError, diagnostic::index::primary_key_violation},
	interface::catalog::{
		id::{column::ColumnId, index::IndexId},
		key::PrimaryKey,
		table::Table,
	},
	key::{any::TaggedKey, catalog::index::IndexEntryKey},
	return_internal_error,
	sort::SortDirection,
	value::index::{encoded::EncodedIndexKey, shape::IndexShape},
};
use reifydb_transaction_api::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		date::Date,
		datetime::DateTime,
		duration::Duration,
		identity::IdentityId,
		row_number::RowNumber,
		time::Time,
		uuid::{Uuid4, Uuid7},
		value_type::ValueType,
	},
};

pub struct PrimaryKeyEncoder {
	shape: IndexShape,
	columns: Vec<(usize, ValueType)>,
}

impl PrimaryKeyEncoder {
	pub fn new(pk_def: &PrimaryKey, table: &Table) -> Result<Self, ValueError> {
		if let Some(column) =
			pk_def.columns.iter().find(|c| matches!(c.constraint.get_type(), ValueType::Digest { .. }))
		{
			return Err(CoreError::PrimaryKeyDigestColumn {
				fragment: Fragment::internal(&column.name),
				column: column.name.clone(),
				ty: column.constraint.get_type(),
			}
			.into());
		}
		let types: Vec<ValueType> = pk_def.columns.iter().map(|c| c.constraint.get_type()).collect();
		let directions = vec![SortDirection::Asc; types.len()];
		let shape = IndexShape::new(&types, &directions)?;
		let positions: HashMap<ColumnId, usize> =
			table.columns.iter().enumerate().map(|(index, column)| (column.id, index)).collect();
		let columns = pk_def
			.columns
			.iter()
			.map(|pk_column| {
				let table_idx = positions
					.get(&pk_column.id)
					.copied()
					.expect("Primary key column not found in table");
				(table_idx, pk_column.constraint.get_type())
			})
			.collect();
		Ok(Self {
			shape,
			columns,
		})
	}

	pub fn key_columns(&self) -> Vec<usize> {
		self.columns.iter().map(|(index, _)| *index).collect()
	}

	pub fn encode(&self, shape: &RowShape, row: &[u8]) -> EncodedIndexKey {
		let mut index_key = self.shape.allocate_key();
		for (pk_idx, (table_idx, column_type)) in self.columns.iter().enumerate() {
			match column_type {
				ValueType::Bool => {
					let val = shape.get::<bool>(row, *table_idx);
					self.shape.set_bool(&mut index_key, pk_idx, val);
				}
				ValueType::Int8 => {
					let val = shape.get::<i8>(row, *table_idx);
					self.shape.set_i8(&mut index_key, pk_idx, val);
				}
				ValueType::Int16 => {
					let val = shape.get::<i16>(row, *table_idx);
					self.shape.set_i16(&mut index_key, pk_idx, val);
				}
				ValueType::Int32 => {
					let val = shape.get::<i32>(row, *table_idx);
					self.shape.set_i32(&mut index_key, pk_idx, val);
				}
				ValueType::Int64 => {
					let val = shape.get::<i64>(row, *table_idx);
					self.shape.set_i64(&mut index_key, pk_idx, val);
				}
				ValueType::Int128 => {
					let val = shape.get::<i128>(row, *table_idx);
					self.shape.set_i128(&mut index_key, pk_idx, val);
				}
				ValueType::Uint8 => {
					let val = shape.get::<u8>(row, *table_idx);
					self.shape.set_u8(&mut index_key, pk_idx, val);
				}
				ValueType::Uint16 => {
					let val = shape.get::<u16>(row, *table_idx);
					self.shape.set_u16(&mut index_key, pk_idx, val);
				}
				ValueType::Uint32 => {
					let val = shape.get::<u32>(row, *table_idx);
					self.shape.set_u32(&mut index_key, pk_idx, val);
				}
				ValueType::Uint64 => {
					let val = shape.get::<u64>(row, *table_idx);
					self.shape.set_u64(&mut index_key, pk_idx, val);
				}
				ValueType::Uint128 => {
					let val = shape.get::<u128>(row, *table_idx);
					self.shape.set_u128(&mut index_key, pk_idx, val);
				}
				ValueType::Float32 => {
					let val = shape.get::<f32>(row, *table_idx);
					self.shape.set_f32(&mut index_key, pk_idx, val);
				}
				ValueType::Float64 => {
					let val = shape.get::<f64>(row, *table_idx);
					self.shape.set_f64(&mut index_key, pk_idx, val);
				}
				ValueType::Date => {
					let val = shape.get::<Date>(row, *table_idx);
					self.shape.set_date(&mut index_key, pk_idx, val);
				}
				ValueType::Time => {
					let val = shape.get::<Time>(row, *table_idx);
					self.shape.set_time(&mut index_key, pk_idx, val);
				}
				ValueType::DateTime => {
					let val = shape.get::<DateTime>(row, *table_idx);
					self.shape.set_datetime(&mut index_key, pk_idx, val);
				}
				ValueType::Duration => {
					let val = shape.get::<Duration>(row, *table_idx);
					self.shape.set_duration(&mut index_key, pk_idx, val);
				}
				ValueType::Uuid4 => {
					let val = shape.get::<Uuid4>(row, *table_idx);
					self.shape.set_uuid4(&mut index_key, pk_idx, val);
				}
				ValueType::Uuid7 => {
					let val = shape.get::<Uuid7>(row, *table_idx);
					self.shape.set_uuid7(&mut index_key, pk_idx, val);
				}
				ValueType::IdentityId => {
					let val = shape.get::<IdentityId>(row, *table_idx);
					self.shape.set_identity_id(&mut index_key, pk_idx, val);
				}
				ValueType::Utf8
				| ValueType::Blob
				| ValueType::Decimal {
					..
				}
				| ValueType::DictionaryId(_)
				| ValueType::Any
				| ValueType::List(_)
				| ValueType::Record(_)
				| ValueType::Tuple(_) => {
					unreachable!("CREATE PRIMARY KEY refuses a {column_type} key column");
				}
				ValueType::Digest {
					..
				} => {
					unreachable!("IndexShape::new rejects a Digest primary key column");
				}
				ValueType::Enum(_) => unreachable!("an enum is stored as its tag, never as one value"),
			}
		}
		index_key
	}
}

pub fn get_primary_key(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	table: &Table,
) -> Result<Option<PrimaryKey>, ValueError> {
	if let Some(_pk_id) = catalog.get_table_pk_id(txn, table.id)? {
		catalog.find_primary_key(txn, table.id)
	} else {
		Ok(None)
	}
}

pub enum Violation<'a> {
	At(&'a Fragment),
	BulkRow(&'a str),
}

pub fn checked_primary_keys(
	txn: &mut Transaction<'_>,
	table: &Table,
	pk: &PrimaryKey,
	encoder: &PrimaryKeyEncoder,
	shape: &RowShape,
	rows: &[EncodedTableRowBuilder],
	violation: &Violation<'_>,
) -> Result<Vec<EncodedIndexKey>, ValueError> {
	let mut seen = HashSet::with_capacity(rows.len());
	let mut keys = Vec::with_capacity(rows.len());
	let mut duplicate = None;
	for (index, row) in rows.iter().enumerate() {
		let key = encoder.encode(shape, row);
		if !seen.insert(key.clone()) {
			duplicate = Some(index);
			break;
		}
		keys.push(key);
	}
	let entries: Vec<TaggedKey> = keys
		.iter()
		.map(|key| IndexEntryKey::new(table.id, IndexId::primary(pk.id), key.clone()).into())
		.collect();
	let taken = txn.contains(&entries)?.into_iter().position(|taken| taken).or(duplicate);
	if let Some(index) = taken {
		let key_columns = pk.columns.iter().map(|c| c.name.clone()).collect();
		let fragment = match violation {
			Violation::At(fragment) => (*fragment).clone(),
			Violation::BulkRow(_) => Fragment::None,
		};
		let error = ValueError(Box::new(primary_key_violation(fragment, table.name.clone(), key_columns)));
		return Err(match violation {
			Violation::At(_) => error,
			Violation::BulkRow(source) => with_row_note(error, source, index),
		});
	}
	Ok(keys)
}

pub fn primary_key_index(
	table: &Table,
	pk: &PrimaryKey,
	keys: Vec<EncodedIndexKey>,
	row_numbers: &[RowNumber],
) -> Vec<(TaggedKey, EncodedBytes)> {
	keys.into_iter()
		.zip(row_numbers)
		.map(|(key, &row_number)| {
			(
				IndexEntryKey::new(table.id, IndexId::primary(pk.id), key).into(),
				EncodedPodRow::new(&u64::from(row_number).to_be_bytes()).into_bytes(),
			)
		})
		.collect()
}

pub struct PrimaryKeyIndex<'a> {
	pk_def: &'a PrimaryKey,
	encoder: Option<PrimaryKeyEncoder>,
	shapes: HashMap<RowShapeId, RowShape>,
	removes: Vec<(TaggedKey, Option<EncodedBytes>)>,
}

impl<'a> PrimaryKeyIndex<'a> {
	pub fn new(pk_def: &'a PrimaryKey) -> Self {
		Self {
			pk_def,
			encoder: None,
			shapes: HashMap::new(),
			removes: Vec::new(),
		}
	}

	pub fn remove(
		&mut self,
		catalog: &Catalog,
		txn: &mut Transaction<'_>,
		table: &Table,
		values: &EncodedBytes,
	) -> Result<(), ValueError> {
		let shape_id = read_shape_id(values);
		let Some(shape) = load_row_shape(&mut self.shapes, catalog, txn, shape_id)? else {
			return_internal_error!("Row shape with id {:?} not found for table {}", shape_id, table.name);
		};
		let encoder = prepare_encoder(&mut self.encoder, self.pk_def, table)?;
		let index_key = encoder.encode(shape, values);
		let index = IndexId::primary(self.pk_def.id);
		let entry = IndexEntryKey::new(table.id, index, index_key);
		let key = entry.into();
		self.removes.push((key, None));
		Ok(())
	}

	pub fn write(self, txn: &mut Transaction<'_>) -> Result<(), ValueError> {
		txn.remove(self.removes)
	}

	pub fn write_silent(self, txn: &mut CommandTransaction) -> Result<(), ValueError> {
		txn.remove_silent(self.removes.into_iter().map(|(key, _)| key).collect())
	}
}

fn load_row_shape<'a>(
	shapes: &'a mut HashMap<RowShapeId, RowShape>,
	catalog: &Catalog,
	transaction: &mut Transaction<'_>,
	shape_id: RowShapeId,
) -> Result<Option<&'a RowShape>, ValueError> {
	match shapes.entry(shape_id) {
		Entry::Occupied(entry) => Ok(Some(entry.into_mut())),
		Entry::Vacant(entry) => {
			let shape = catalog.get_or_load_row_shape(shape_id, transaction)?;
			Ok(shape.map(|shape| &*entry.insert(shape)))
		}
	}
}

fn prepare_encoder<'a>(
	encoder: &'a mut Option<PrimaryKeyEncoder>,
	key: &PrimaryKey,
	table: &Table,
) -> Result<&'a PrimaryKeyEncoder, ValueError> {
	match encoder {
		Some(encoder) => Ok(encoder),
		None => build_encoder(encoder, key, table),
	}
}

fn build_encoder<'a>(
	encoder: &'a mut Option<PrimaryKeyEncoder>,
	key: &PrimaryKey,
	table: &Table,
) -> Result<&'a PrimaryKeyEncoder, ValueError> {
	let built = PrimaryKeyEncoder::new(key, table)?;
	let encoder = encoder.insert(built);
	Ok(encoder)
}

pub fn with_row_note(mut error: ValueError, source_name: &str, row_idx: usize) -> ValueError {
	error.0.notes.push(format!("row {} of the bulk insert into `{}`", row_idx + 1, source_name));
	error
}
