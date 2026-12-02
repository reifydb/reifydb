// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	sync::{Arc, atomic::Ordering},
};

use reifydb_catalog::{catalog::Catalog, vtable::system::operator_libary::OperatorLibrary};
use reifydb_core::{
	actors::flow::FlowWriterRegistry,
	commit::{position::ReaderPosition, queue::CommitQueue, tracker::WriteTracker},
	common::CommitVersion,
	error::diagnostic::engine::read_only_rejection,
	event::Event,
	flow::operator::OperatorDef,
	interface::catalog::flow::OperatorId,
	util::ioc::IocContainer,
};
use reifydb_runtime::actor::{mailbox::ActorRef, system::ActorSpawner};
use reifydb_store_operator::store::OperatorStore;
use reifydb_transaction::{
	dictionary::DictionaryAllocatorRegistry,
	error::TransactionError,
	interceptor::interceptors::Interceptors,
	multi::{lease::VersionLeaseGuard, transaction::MultiTransaction},
	single::SingleTransaction,
	transaction::{Transaction, query::QueryTransaction},
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{duration::Duration, identity::IdentityId},
};
use tracing::instrument;

use crate::{
	bulk_insert::builder::{BulkInsertBuilder, Unchecked, Validated},
	engine::StandardEngine,
	queue::wake::QueueWakeRegistry,
	vm::{executor::Executor, flow_lineage::ViewLineage, services::Services},
};

impl StandardEngine {
	pub fn create_interceptors(&self) -> Interceptors {
		self.interceptors.create()
	}

	pub fn dictionary_allocators(&self) -> DictionaryAllocatorRegistry {
		self.dictionary_allocators.clone()
	}

	pub fn write_tracker(&self) -> WriteTracker {
		self.executor
			.ioc
			.try_resolve::<CommitQueue>()
			.map_or_else(WriteTracker::detached, |queue| queue.write_tracker())
	}

	pub fn add_interceptor_factory(&self, factory: Arc<dyn Fn(&mut Interceptors) + Send + Sync>) {
		self.interceptors.add_late(factory);
	}

	#[instrument(name = "engine::transaction::begin_query_at_version", level = "trace", skip(self, lease), fields(version = %lease.version().0
    ))]
	pub fn begin_query_at_version(
		&self,
		lease: &VersionLeaseGuard,
		identity: IdentityId,
	) -> Result<QueryTransaction, ValueError> {
		let id = self.generate_transaction_id();
		let context = self.transaction_context(id, identity);
		let mut txn = QueryTransaction::new(
			self.multi.begin_query_at_version(id, lease)?,
			self.single.clone(),
			context,
		);
		txn.set_executor(Arc::new(self.executor.clone()));
		txn.set_dictionary_allocators(self.dictionary_allocators.clone());
		Ok(txn)
	}

	#[instrument(name = "engine::acquire_version_lease", level = "trace", skip(self), fields(version = %version.0))]
	pub fn acquire_version_lease(&self, version: CommitVersion) -> Result<VersionLeaseGuard, ValueError> {
		self.multi.acquire_version_lease(version)
	}

	#[instrument(name = "engine::acquire_current_snapshot_lease", level = "trace", skip(self))]
	pub fn acquire_current_snapshot_lease(&self) -> Result<(CommitVersion, VersionLeaseGuard), ValueError> {
		self.multi.acquire_current_snapshot_lease()
	}

	#[inline]
	pub fn multi(&self) -> &MultiTransaction {
		&self.multi
	}

	#[inline]
	pub fn multi_owned(&self) -> MultiTransaction {
		self.multi.clone()
	}

	#[inline]
	pub fn spawner(&self) -> ActorSpawner {
		self.multi.spawner()
	}

	#[inline]
	pub fn single(&self) -> &SingleTransaction {
		&self.single
	}

	#[inline]
	pub fn single_owned(&self) -> SingleTransaction {
		self.single.clone()
	}

	#[inline]
	pub fn emit<E: Event>(&self, event: E) {
		self.event_bus.emit(event)
	}

	#[inline]
	pub fn catalog(&self) -> Catalog {
		self.catalog.clone()
	}

	#[inline]
	pub fn services(&self) -> Arc<Services> {
		self.executor.services().clone()
	}

	#[inline]
	pub fn operator_store(&self) -> &OperatorLibrary {
		&self.operator_library
	}

	pub fn apply_operator_names(
		&self,
		txn: &mut Transaction<'_>,
	) -> Result<HashMap<OperatorId, String>, ValueError> {
		let mut names = HashMap::new();
		for dag in self.catalog.list_flow_dags_asc(txn)? {
			for id in dag.get_operator_ids() {
				if let Some(node) = dag.get_operator(&id)
					&& let OperatorDef::Apply {
						operator: name,
						..
					} = &node.ty
				{
					names.insert(id, name.clone());
				}
			}
		}
		Ok(names)
	}

	pub fn saved_lookup_floor(&self) -> Result<Option<CommitVersion>, ValueError> {
		let mut query = self.begin_query(IdentityId::system())?;
		let flows = self.catalog().list_flow_dags_asc(&mut Transaction::Query(&mut query))?;
		let operators = self.operator_state();
		let mut version_floor = None;
		for flow in flows {
			let has_lookup = flow.get_operator_ids().any(|id| {
				flow.get_operator(&id).is_some_and(|node| matches!(node.ty, OperatorDef::Lookup { .. }))
			});
			if !has_lookup {
				continue;
			}
			let saved = operators.checkpoint_get(flow.id)?.map(|checkpoint| checkpoint.version);
			if let Some(saved) = saved.filter(|saved| *saved > CommitVersion::BEFORE_FIRST) {
				version_floor =
					Some(version_floor.map_or(saved, |held: CommitVersion| held.min(saved)));
			}
		}
		Ok(version_floor)
	}

	pub fn operator_state(&self) -> OperatorStore {
		self.operator_state.clone()
	}

	#[inline]
	pub fn current_version(&self) -> Result<CommitVersion, ValueError> {
		self.multi.current_version()
	}

	#[inline]
	pub fn done_until(&self) -> CommitVersion {
		self.multi.done_until()
	}

	#[inline]
	pub fn query_done_until(&self) -> CommitVersion {
		self.multi.query_done_until()
	}

	#[inline]
	pub fn oracle_window_count(&self) -> usize {
		self.multi.oracle_window_count()
	}

	#[inline]
	pub fn wait_for_mark_timeout(&self, version: CommitVersion, timeout: Duration) -> bool {
		self.multi.wait_for_mark_timeout(version, timeout)
	}

	#[inline]
	pub fn notify_on_mark(&self, version: CommitVersion, callback: Box<dyn FnOnce() + Send>) {
		self.multi.notify_on_mark(version, callback);
	}

	#[inline]
	pub fn executor(&self) -> Executor {
		self.executor.clone()
	}

	#[inline]
	pub fn view_lineage(&self) -> ViewLineage {
		self.executor.view_lineage.clone()
	}

	#[inline]
	pub fn ioc(&self) -> &IocContainer {
		&self.executor.ioc
	}

	#[inline]
	pub fn queue_wake(&self) -> QueueWakeRegistry {
		self.ioc().resolve::<QueueWakeRegistry>().expect("StandardEngine::new registers the QueueWakeRegistry")
	}

	#[inline]
	pub fn flow_writers(&self) -> FlowWriterRegistry {
		self.ioc()
			.resolve::<FlowWriterRegistry>()
			.expect("StandardEngine::new registers the FlowWriterRegistry")
	}

	#[inline]
	pub fn actor<M: 'static>(&self) -> Option<ActorRef<M>>
	where
		ActorRef<M>: Send + Sync,
	{
		self.executor.ioc.try_resolve::<ActorRef<M>>()
	}

	#[inline]
	pub fn commit_released(&self) -> CommitVersion {
		self.executor.ioc.resolve::<CommitQueue>().expect("CommitQueue must be registered").released_through()
	}

	#[inline]
	pub fn reader_position(&self) -> CommitVersion {
		self.executor.ioc.try_resolve::<ReaderPosition>().map(|w| w.get()).unwrap_or(CommitVersion(0))
	}

	pub fn set_read_only(&self) {
		self.read_only.store(true, Ordering::SeqCst);
	}

	pub fn is_read_only(&self) -> bool {
		self.read_only.load(Ordering::SeqCst)
	}

	pub(crate) fn reject_if_read_only(&self) -> Result<(), ValueError> {
		if self.is_read_only() {
			return Err(ValueError(Box::new(read_only_rejection(Fragment::None))));
		}
		Ok(())
	}

	pub fn set_shutting_down(&self) {
		self.shutting_down.store(true, Ordering::SeqCst);
	}

	pub fn is_shutting_down(&self) -> bool {
		self.shutting_down.load(Ordering::SeqCst)
	}

	pub(crate) fn reject_if_shutting_down(&self, identity: IdentityId) -> Result<(), ValueError> {
		if self.is_shutting_down() && !identity.is_system() {
			return Err(TransactionError::ShuttingDown.into());
		}
		Ok(())
	}

	pub fn bulk_insert<'e>(&'e self, identity: IdentityId) -> BulkInsertBuilder<'e, Validated> {
		BulkInsertBuilder::new(self, identity)
	}

	pub fn bulk_insert_unchecked<'e>(&'e self, identity: IdentityId) -> BulkInsertBuilder<'e, Unchecked> {
		BulkInsertBuilder::new_unchecked(self, identity)
	}
}
