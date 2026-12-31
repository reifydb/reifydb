// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicU64, Ordering},
};

use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{id::object::ViewId, source::Source},
};
use reifydb_value::value::identity::IdentityId;

use crate::define_event;

#[derive(Debug, Clone)]
pub struct CatalogStamp(Arc<AtomicU64>);

impl Default for CatalogStamp {
	fn default() -> Self {
		Self::new()
	}
}

impl CatalogStamp {
	pub fn new() -> Self {
		Self(Arc::new(AtomicU64::new(0)))
	}

	pub fn record(&self, version: CommitVersion) {
		self.0.fetch_max(version.0, Ordering::SeqCst);
	}

	pub fn may_read(&self, tx_version: CommitVersion, pending: bool) -> bool {
		!pending && tx_version.0 >= self.0.load(Ordering::SeqCst)
	}

	pub fn is_fresh(&self, entry: CommitVersion) -> bool {
		entry.0 >= self.0.load(Ordering::SeqCst)
	}

	pub fn may_use(&self, entry: CommitVersion, tx_version: CommitVersion) -> bool {
		entry <= tx_version && self.is_fresh(entry)
	}

	pub fn may_store(&self, tx_version: CommitVersion, pending: bool) -> bool {
		!pending && tx_version.0 >= self.0.load(Ordering::SeqCst)
	}
}

#[derive(Debug, Clone)]
pub enum CatalogChangedEventPayload {
	SourceCreated {
		source: Source,
	},
	FlowPoisoned {
		view: ViewId,
		reason: String,
	},
}

define_event! {
	pub struct CatalogChangedEvent {
		pub version: CommitVersion,
		pub payloads: Vec<CatalogChangedEventPayload>,
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AccessScope {
	Everyone,
	Identities(Vec<IdentityId>),
}

define_event! {
	pub struct AccessChangedEvent {
		pub version: CommitVersion,
		pub scope: AccessScope,
	}
}
