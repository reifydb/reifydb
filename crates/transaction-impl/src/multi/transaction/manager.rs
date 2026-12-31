// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::common::{CommitVersion, progress::CommitProgress};
use reifydb_transaction_api::TransactionId;

use crate::multi::transaction::{version::CommitProgressProvider, *};

impl<L> TransactionManager<L>
where
	L: CommitProgressProvider,
{
	pub fn progress(&self) -> Result<CommitProgress, ValueError> {
		self.inner.versions.progress()
	}
}

#[derive(Clone)]
pub enum TransactionKind {
	Current(CommitVersion),
	TimeTravel(CommitVersion),
}

pub struct TransactionManagerQuery<L>
where
	L: CommitProgressProvider,
{
	id: TransactionId,
	engine: TransactionManager<L>,
	transaction: TransactionKind,
	registered: Option<CommitVersion>,
}

impl<L> Clone for TransactionManagerQuery<L>
where
	L: CommitProgressProvider,
{
	fn clone(&self) -> Self {
		Self {
			id: self.id,
			engine: self.engine.clone(),
			transaction: self.transaction.clone(),
			registered: None,
		}
	}
}

impl<L> TransactionManagerQuery<L>
where
	L: CommitProgressProvider,
{
	pub fn new_current(id: TransactionId, engine: TransactionManager<L>, version: CommitVersion) -> Self {
		Self {
			id,
			engine,
			transaction: TransactionKind::Current(version),
			registered: Some(version),
		}
	}

	pub fn new_time_travel(id: TransactionId, engine: TransactionManager<L>, version: CommitVersion) -> Self {
		Self {
			id,
			engine,
			transaction: TransactionKind::TimeTravel(version),
			registered: None,
		}
	}

	pub fn id(&self) -> TransactionId {
		self.id
	}

	pub fn version(&self) -> CommitVersion {
		match self.transaction {
			TransactionKind::Current(version) => version,
			TransactionKind::TimeTravel(version) => version,
		}
	}

	pub fn read_as_of_version_exclusive(&mut self, version: CommitVersion) {
		self.transaction = TransactionKind::TimeTravel(CommitVersion(version.0.saturating_sub(1)));
	}
}

impl<L> Drop for TransactionManagerQuery<L>
where
	L: CommitProgressProvider,
{
	fn drop(&mut self) {
		if let Some(version) = self.registered.take() {
			self.engine.inner.done_query(version);
		}
	}
}
