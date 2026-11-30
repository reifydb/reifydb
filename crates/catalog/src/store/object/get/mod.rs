// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::catalog::object::{Object, ObjectId},
	internal,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn get_object(rx: &mut Transaction<'_>, object: impl Into<ObjectId>) -> Result<Object, ValueError> {
		let object_id = object.into();

		CatalogStore::find_object(rx, object_id)?.ok_or_else(|| {
			let object_type = match object_id {
				ObjectId::Table(_) => "Table",
				ObjectId::View(_) => "View",
				ObjectId::TableVirtual(_) => "TableVirtual",
				ObjectId::RingBuffer(_) => "RingBuffer",
				ObjectId::Dictionary(_) => "Dictionary",
				ObjectId::Series(_) => "Series",
				ObjectId::Queue(_) => "Queue",
			};

			ValueError(Box::new(internal!(
				"{} with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				object_type,
				object_id
			)))
		})
	}
}

#[cfg(test)]
pub mod tests;
