// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections;

use collections::HashSet;
use reifydb_model::{
	interface::catalog::{
		change::CatalogTrackPrimaryKeyChangeOperations,
		id::{column::ColumnId, index::PrimaryKeyId},
		object::ObjectId,
	},
	key::catalog::index::PrimaryKeyKey,
	return_internal_error,
};
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	CatalogStore,
	error::CatalogError,
	store::{
		primary_key::shape::{primary_key, serialize_column_ids},
		sequence::system::SystemSequence,
	},
};

pub struct PrimaryKeyToCreate {
	pub object: ObjectId,
	pub column_ids: Vec<ColumnId>,
}

impl CatalogStore {
	pub(crate) fn create_primary_key(
		txn: &mut AdminTransaction,
		to_create: PrimaryKeyToCreate,
	) -> Result<PrimaryKeyId, ValueError> {
		Self::reject_empty_columns(&to_create)?;
		Self::reject_unknown_columns(txn, &to_create)?;
		Self::forget_replaced_primary_key(txn, to_create.object)?;
		let id = Self::allocate_primary_key_row(txn, &to_create)?;
		Self::link_primary_key_to_object(txn, to_create.object, id)?;
		if let Some(primary_key) = Self::find_primary_key(&mut Transaction::Admin(&mut *txn), to_create.object)?
		{
			txn.track_primary_key_created(to_create.object, primary_key)?;
		}
		Ok(id)
	}

	#[inline]
	fn reject_empty_columns(to_create: &PrimaryKeyToCreate) -> Result<(), ValueError> {
		if to_create.column_ids.is_empty() {
			return Err(CatalogError::PrimaryKeyEmpty {
				fragment: Fragment::None,
			}
			.into());
		}
		Ok(())
	}

	#[inline]
	fn reject_unknown_columns(
		txn: &mut AdminTransaction,
		to_create: &PrimaryKeyToCreate,
	) -> Result<(), ValueError> {
		let source_columns = Self::list_columns(&mut Transaction::Admin(&mut *txn), to_create.object)?;
		let source_column_ids: HashSet<_> = source_columns.iter().map(|c| c.id).collect();

		for column_id in &to_create.column_ids {
			if !source_column_ids.contains(column_id) {
				return Err(CatalogError::PrimaryKeyColumnNotFound {
					fragment: Fragment::None,
					column_id: column_id.0,
				}
				.into());
			}
		}
		Ok(())
	}

	#[inline]
	fn forget_replaced_primary_key(txn: &mut AdminTransaction, object: ObjectId) -> Result<(), ValueError> {
		let Some(replaced) = Self::find_primary_key(&mut Transaction::Admin(&mut *txn), object)? else {
			return Ok(());
		};
		txn.remove(vec![(PrimaryKeyKey::new(replaced.id).into(), None)])?;
		txn.track_primary_key_deleted(object, replaced)?;
		Ok(())
	}

	#[inline]
	fn allocate_primary_key_row(
		txn: &mut AdminTransaction,
		to_create: &PrimaryKeyToCreate,
	) -> Result<PrimaryKeyId, ValueError> {
		let id = SystemSequence::next_primary_key_id(txn)?;

		let mut row = primary_key::allocate();
		primary_key::set_id(&mut row, id.0);
		primary_key::set_source(&mut row, to_create.object.as_u64());
		primary_key::set_column_ids(&mut row, &serialize_column_ids(&to_create.column_ids));

		txn.set(vec![(PrimaryKeyKey::new(id).into(), row.freeze().into())])?;
		Ok(id)
	}

	#[inline]
	fn link_primary_key_to_object(
		txn: &mut AdminTransaction,
		object: ObjectId,
		id: PrimaryKeyId,
	) -> Result<(), ValueError> {
		match object {
			ObjectId::Table(table_id) => {
				Self::set_table_primary_key(txn, table_id, id)?;
			}
			ObjectId::View(view_id) => {
				Self::set_view_primary_key(txn, view_id, id)?;
			}
			ObjectId::TableVirtual(_) => {
				return_internal_error!(
					"Cannot create primary key for virtual table. Virtual tables do not support primary keys."
				);
			}
			ObjectId::RingBuffer(ringbuffer_id) => {
				Self::set_ringbuffer_primary_key(txn, ringbuffer_id, id)?;
			}
			ObjectId::Dictionary(_) => {
				return_internal_error!(
					"Cannot create primary key for dictionary. Dictionaries have their own key structure."
				);
			}
			ObjectId::Queue(_) => {
				return_internal_error!(
					"Cannot create primary key for queue. Queue items are addressed by row number."
				);
			}
			ObjectId::Series(_) => {
				return_internal_error!(
					"Cannot create primary key for series. Series use timestamp-based key ordering."
				);
			}
		}
		Ok(())
	}
}

#[cfg(test)]
pub mod tests;
