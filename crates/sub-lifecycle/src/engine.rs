// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::key::encoded::EncodedKeyRange;
use reifydb_core::{
	actors::flow::FlowWriterRegistry,
	event::EventBus,
	interface::{
		WithEventBus,
		store::{SingleVersionBatch, SingleVersionRange},
	},
};
use reifydb_engine_api::{engine::StandardEngine, queue::wake::QueueWakeRegistry};
use reifydb_model::common::CommitVersion;
use reifydb_runtime::{
	context::{RuntimeContext, clock::Clock, transaction::TransactionContext},
	version_epoch::VersionEpoch,
};
use reifydb_transaction_api::{
	single::SingleTransaction,
	transaction::{command::CommandTransaction, query::QueryTransaction},
};
use reifydb_value::{error::ValueError, value::identity::IdentityId};

pub trait LifecycleEngine: Clone + Send + Sync + 'static {
	fn begin_query(&self, identity: IdentityId) -> Result<QueryTransaction, ValueError>;

	fn begin_command(&self, identity: IdentityId) -> Result<CommandTransaction, ValueError>;

	fn single_range(&self, range: EncodedKeyRange, limit: u64) -> Result<SingleVersionBatch, ValueError>;

	fn current_version(&self) -> Result<CommitVersion, ValueError>;

	fn catalog(&self) -> Catalog;

	fn runtime_context(&self) -> &RuntimeContext;

	fn clock(&self) -> &Clock;

	fn version_epoch(&self) -> &VersionEpoch;

	fn event_bus(&self) -> &EventBus;

	fn queue_wake(&self) -> QueueWakeRegistry;

	fn single_owned(&self) -> SingleTransaction;

	fn flow_writers(&self) -> FlowWriterRegistry;
}

impl LifecycleEngine for StandardEngine {
	fn begin_query(&self, identity: IdentityId) -> Result<QueryTransaction, ValueError> {
		StandardEngine::begin_query(self, identity)
	}

	fn begin_command(&self, identity: IdentityId) -> Result<CommandTransaction, ValueError> {
		StandardEngine::begin_command(self, identity)
	}

	fn single_range(&self, range: EncodedKeyRange, limit: u64) -> Result<SingleVersionBatch, ValueError> {
		let store = StandardEngine::single_owned(self).read_store();
		let ctx = TransactionContext::system(StandardEngine::runtime_context(self).clone());
		SingleVersionRange::range_batch(&store, &ctx, range, limit)
	}

	fn current_version(&self) -> Result<CommitVersion, ValueError> {
		StandardEngine::current_version(self)
	}

	fn catalog(&self) -> Catalog {
		StandardEngine::catalog(self)
	}

	fn runtime_context(&self) -> &RuntimeContext {
		StandardEngine::runtime_context(self)
	}

	fn clock(&self) -> &Clock {
		StandardEngine::clock(self)
	}

	fn version_epoch(&self) -> &VersionEpoch {
		StandardEngine::version_epoch(self)
	}

	fn event_bus(&self) -> &EventBus {
		WithEventBus::event_bus(self)
	}

	fn queue_wake(&self) -> QueueWakeRegistry {
		StandardEngine::queue_wake(self)
	}

	fn single_owned(&self) -> SingleTransaction {
		StandardEngine::single_owned(self)
	}

	fn flow_writers(&self) -> FlowWriterRegistry {
		StandardEngine::flow_writers(self)
	}
}
