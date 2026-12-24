// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod persistent;
pub mod point;
pub mod range;

use std::ops::Bound;

use reifydb_core::interface::store::EntryKind;
use reifydb_model::common::CommitVersion;
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_store_commit::{
	MultiVersionScope, RangeBatch, RangeCursor, TierBatch, VersionedGetResult, store::CommitStore,
};
use reifydb_value::error::ValueError;

pub trait TierStorage: Send + Sync + Clone + 'static {
	fn get(
		&self,
		ctx: &TransactionContext,
		table: EntryKind,
		keys: &[&[u8]],
		version: CommitVersion,
	) -> Result<Vec<VersionedGetResult>, ValueError>;

	fn set(&self, version: CommitVersion, batches: TierBatch) -> Result<(), ValueError>;

	fn range_next(
		&self,
		ctx: &TransactionContext,
		table: EntryKind,
		cursor: &mut RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> Result<RangeBatch, ValueError>;

	fn range_rev_next(
		&self,
		ctx: &TransactionContext,
		table: EntryKind,
		cursor: &mut RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> Result<RangeBatch, ValueError>;

	fn ensure_table(&self, table: EntryKind) -> Result<(), ValueError>;
}

impl TierStorage for CommitStore {
	fn get(
		&self,
		_ctx: &TransactionContext,
		table: EntryKind,
		keys: &[&[u8]],
		version: CommitVersion,
	) -> Result<Vec<VersionedGetResult>, ValueError> {
		Ok(keys.iter().map(|&key| CommitStore::get(self, table, key, version)).collect())
	}

	fn set(&self, version: CommitVersion, batches: TierBatch) -> Result<(), ValueError> {
		CommitStore::set(self, version, batches);
		Ok(())
	}

	fn range_next(
		&self,
		_ctx: &TransactionContext,
		table: EntryKind,
		cursor: &mut RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> Result<RangeBatch, ValueError> {
		Ok(CommitStore::range_next(self, table, cursor, start, end, scope, batch_size))
	}

	fn range_rev_next(
		&self,
		_ctx: &TransactionContext,
		table: EntryKind,
		cursor: &mut RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> Result<RangeBatch, ValueError> {
		Ok(CommitStore::range_rev_next(self, table, cursor, start, end, scope, batch_size))
	}

	fn ensure_table(&self, table: EntryKind) -> Result<(), ValueError> {
		CommitStore::ensure_table(self, table);
		Ok(())
	}
}
