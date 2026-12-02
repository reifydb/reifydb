// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::catalog::{
		id::{buffer::QueueId, object::ViewId},
		storage::StorageId,
		view::{View, ViewKind, ViewStorageKind},
	},
	key::{
		catalog::object::{ViewKey, ViewQueueKey, ViewRingBufferKey},
		namespace::NamespaceViewKey,
		row::meta::RowSettingsKey,
	},
};
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::object::drop::{drop_object_catalog_metadata, drop_object_partitions},
};

impl CatalogStore {
	pub(crate) fn drop_view(txn: &mut AdminTransaction, view: ViewId) -> Result<(), ValueError> {
		let (pk_id, deferred, queue) =
			if let Some(view_def) = Self::find_view(&mut Transaction::Admin(&mut *txn), view)? {
				txn.remove(vec![(NamespaceViewKey::new(view_def.namespace(), view).into(), None)])?;
				Self::drop_view_family_metadata(txn, view, view_def.storage_kind())?;
				let queue: Option<QueueId> = match &view_def {
					View::Queue(queue_view) => Some(queue_view.queue),
					_ => None,
				};
				(view_def.primary_key().map(|pk| pk.id), view_def.kind() == ViewKind::Deferred, queue)
			} else {
				(None, false, None)
			};

		if let Some(queue) = queue {
			Self::drop_view_queue(txn, queue)?;
		}
		drop_object_catalog_metadata(txn, view.into(), pk_id)?;
		if !deferred {
			drop_object_partitions(txn, view.into())?;
		}

		txn.remove(vec![(RowSettingsKey::new(StorageId::View(view)).into(), None)])?;

		txn.remove(vec![(ViewKey::new(view).into(), None)])?;

		Ok(())
	}

	fn drop_view_family_metadata(
		txn: &mut AdminTransaction,
		view: ViewId,
		kind: ViewStorageKind,
	) -> Result<(), ValueError> {
		match kind {
			ViewStorageKind::Table => Ok(()),
			ViewStorageKind::RingBuffer => {
				txn.remove(vec![(ViewRingBufferKey::new(view).into(), None)])?;
				Ok(())
			}
			ViewStorageKind::Series => Ok(()),
			ViewStorageKind::Queue => {
				txn.remove(vec![(ViewQueueKey::new(view).into(), None)])?;
				Ok(())
			}
		}
	}
}

#[cfg(test)]
pub mod tests;
