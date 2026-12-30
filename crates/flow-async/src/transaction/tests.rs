// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_catalog_impl::testing_catalog;
use reifydb_core::commit::tracker::WriteTracker;
use reifydb_model::{actors::pending::Pending, common::CommitVersion};
use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	transaction::TransactionContext,
};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::interceptor::interceptors::Interceptors;
use reifydb_value::value::datetime::DateTime;

use crate::transaction::{DeferredParams, FlowTransaction, deferred::DeferredTransaction, substrate::FlowSubstrate};

pub struct FlowTxnBuilder<'a> {
	engine: &'a TestEngine,
	version: CommitVersion,
	clock: Clock,
	catalog: Catalog,
}

impl<'a> FlowTxnBuilder<'a> {
	pub fn at(mut self, version: CommitVersion) -> Self {
		self.version = version;
		self
	}

	pub fn clock_millis(mut self, millis: u64) -> Self {
		self.clock = Clock::Mock(MockClock::from_millis(millis));
		self
	}

	pub fn catalog(mut self, catalog: Catalog) -> Self {
		self.catalog = catalog;
		self
	}

	pub fn deferred(self) -> DeferredTransaction {
		let version = self.version;
		let mut txn = DeferredTransaction::new(DeferredParams {
			ctx: Arc::new(TransactionContext::system(self.engine.runtime_context().clone())),
			version,
			pending: Pending::new(),
			query: Some(self
				.engine
				.multi()
				.begin_query(self.engine.multi().generate_transaction_id())
				.unwrap()),
			state_query: Some(self
				.engine
				.multi()
				.begin_query(self.engine.multi().generate_transaction_id())
				.unwrap()),
			catalog: self.catalog,
			interceptors: Interceptors::new(),
			clock: self.clock,
			substrate: FlowSubstrate::with_dictionary(
				self.engine.inner().dictionary_allocators(),
				self.engine.inner().operator_state(),
				WriteTracker::detached(),
			),
			lookup: None,
		});
		txn.set_batch_time(Some(DateTime::from_millis(0)));
		txn
	}
}

pub trait FlowTxn {
	fn flow_txn(&self) -> FlowTxnBuilder<'_>;
}

impl FlowTxn for TestEngine {
	fn flow_txn(&self) -> FlowTxnBuilder<'_> {
		FlowTxnBuilder {
			engine: self,
			version: CommitVersion(1),
			clock: self.clock().clone(),
			catalog: testing_catalog(),
		}
	}
}
