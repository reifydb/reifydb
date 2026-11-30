// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::interface::catalog::object::{Object, ObjectId};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::{CatalogStore, vtable::VTableRegistry};

impl CatalogStore {
	pub(crate) fn find_object(
		rx: &mut Transaction<'_>,
		object: impl Into<ObjectId>,
	) -> Result<Option<Object>, ValueError> {
		let object_id = object.into();

		match object_id {
			ObjectId::Table(table_id) => {
				if let Some(table) = Self::find_table(rx, table_id)? {
					Ok(Some(Object::Table(table)))
				} else {
					Ok(None)
				}
			}
			ObjectId::View(view_id) => {
				if let Some(view) = Self::find_view(rx, view_id)? {
					Ok(Some(Object::View(view)))
				} else {
					Ok(None)
				}
			}
			ObjectId::TableVirtual(vtable_id) => {
				if let Some(vtable) = VTableRegistry::find_vtable(rx, vtable_id)? {
					let vtable = Arc::try_unwrap(vtable).unwrap_or_else(|arc| (*arc).clone());
					Ok(Some(Object::TableVirtual(vtable)))
				} else {
					Ok(None)
				}
			}
			ObjectId::RingBuffer(_ringbuffer_id) => {
				// TODO: `Object` has no RingBuffer variant to return.
				Ok(None)
			}
			ObjectId::Dictionary(_dictionary_id) => {
				// TODO: `Object` has no Dictionary variant to return.
				Ok(None)
			}
			ObjectId::Series(_series_id) => {
				// TODO: `Object` has no Series variant to return.
				Ok(None)
			}
			ObjectId::Queue(_queue_id) => Ok(None),
		}
	}
}

#[cfg(test)]
pub mod tests;
