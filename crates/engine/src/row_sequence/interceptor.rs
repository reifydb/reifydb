// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog::catalog::Catalog;
use reifydb_core::{common::CommitVersion, interface::catalog::storage::StorageId};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_transaction::{
	change::Change,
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

fn dropped<'a, T>(
	changes: &'a [Change<T>],
	storage: impl Fn(&T) -> StorageId + 'a,
) -> impl Iterator<Item = StorageId> + 'a {
	changes.iter().filter_map(move |change| match (&change.pre, &change.post) {
		(Some(pre), None) => Some(storage(pre)),
		_ => None,
	})
}

impl PostCommitInterceptor for RowSequenceDropInterceptor {
	fn intercept(&self, ctx: &mut PostCommitContext) -> Result<(), ValueError> {
		if ctx.version == CommitVersion(0) {
			return Ok(());
		}

		let changes = &ctx.changes;
		let storages = dropped(&changes.table, |table| StorageId::from(table.id))
			.chain(dropped(&changes.view, |view| StorageId::View(view.id())))
			.chain(dropped(&changes.ringbuffer, |ringbuffer| StorageId::from(ringbuffer.id)))
			.chain(dropped(&changes.series, |series| StorageId::series(series.id)))
			.chain(dropped(&changes.queue, |queue| StorageId::from(queue.id)))
			.collect::<Vec<_>>();
		if storages.is_empty() {
			return Ok(());
		}

		if let Err(err) = self.forget(storages) {
			panic!("row sequence removal failed after drop at version {}: {}", ctx.version.0, err);
		}

		Ok(())
	}
}
