// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_model::{common::CommitVersion, interface::catalog::storage::StorageId};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_transaction_api::{
	change::{TransactionalCatalogChanges, entry::Change},
	interceptor::transaction::{PostCommitContext, PostCommitInterceptor},
	single::SingleTransaction,
};
use reifydb_value::error::ValueError;

pub struct RowSequenceDropInterceptor {
	catalog: Catalog,
	single: SingleTransaction,
	ctx: Arc<TransactionContext>,
}

impl RowSequenceDropInterceptor {
	pub fn new(catalog: Catalog, single: SingleTransaction, ctx: Arc<TransactionContext>) -> Self {
		Self {
			catalog,
			single,
			ctx,
		}
	}

	fn forget(&self, dropped: Vec<StorageId>) -> Result<(), ValueError> {
		if !self.single.commit_log_enabled() {
			for storage in dropped {
				self.catalog.forget_row_sequence(None, storage)?;
			}
			return Ok(());
		}
		self.single.sync_commit_log();
		for storage in dropped {
			self.catalog.forget_row_sequence(Some((&self.single, &self.ctx)), storage)?;
		}
		Ok(())
	}
}

struct DroppedStorages {
	storages: Vec<StorageId>,
}

impl DroppedStorages {
	fn add<T, S>(&mut self, changes: &[Change<T>], storage: S)
	where
		S: Fn(&T) -> StorageId,
	{
		self.storages.extend(changes.iter().filter_map(|change| match (&change.pre, &change.post) {
			(Some(pre), None) => Some(storage(pre)),
			_ => None,
		}));
	}
}

fn dropped_storages(changes: &TransactionalCatalogChanges) -> Vec<StorageId> {
	let mut dropped = DroppedStorages {
		storages: Vec::new(),
	};
	dropped.add(&changes.table, |table| StorageId::from(table.id));
	dropped.add(&changes.view, |view| StorageId::View(view.id()));
	dropped.add(&changes.ringbuffer, |ringbuffer| StorageId::from(ringbuffer.id));
	dropped.add(&changes.series, |series| StorageId::series(series.id));
	dropped.add(&changes.queue, |queue| StorageId::from(queue.id));
	dropped.storages
}

impl PostCommitInterceptor for RowSequenceDropInterceptor {
	fn intercept(&self, ctx: &mut PostCommitContext) -> Result<(), ValueError> {
		if ctx.version == CommitVersion(0) {
			return Ok(());
		}

		let storages = dropped_storages(&ctx.changes);
		if storages.is_empty() {
			return Ok(());
		}

		if let Err(err) = self.forget(storages) {
			panic!("row sequence removal failed after drop at version {}: {}", ctx.version.0, err);
		}

		Ok(())
	}
}
