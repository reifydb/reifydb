// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem::take, sync::Arc};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::event::{
	EventBus,
	catalog::{CatalogChangedEvent, CatalogChangedEventPayload},
};
use reifydb_model::{
	common::CommitVersion,
	execution::{ErrorOrigin, ExecutionResult},
	interface::{
		catalog::object::ObjectId,
		change::{Change, ChangeOrigin},
	},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	params::Params,
	reifydb_assertions,
};
use tracing::instrument;

use crate::{
	TransactionId,
	accumulator::ChangeAccumulator,
	change::{RowChange, TransactionalCatalogChanges, TransactionalChanges, entry::OperationType},
	dictionary::{DictionaryAllocatorRegistry, store::remove_dictionary_entries},
	error::TransactionError,
	interceptor::{
		interceptors::Interceptors,
		transaction::{PostCommitContext, PrePublishContext},
	},
	multi::transaction::{MultiTransaction, write::MultiWriteTransaction},
	queue::scheduling::remove_queue_scheduling_state,
	single::{SingleTransaction, read::SingleReadTransaction, write::SingleWriteTransaction},
	transaction::{RqlExecutor, Transaction},
};

pub(crate) mod data;
pub(crate) mod interceptors;

pub struct AdminTransaction {
	pub multi: MultiTransaction,
	pub single: SingleTransaction,
	state: TransactionState,

	pub cmd: Option<MultiWriteTransaction>,
	pub event_bus: EventBus,
	pub changes: TransactionalCatalogChanges,

	pub(crate) row_changes: Vec<RowChange>,
	pub interceptors: Interceptors,

	pub(crate) accumulator: ChangeAccumulator,

	context: Arc<TransactionContext>,

	pub(crate) executor: Option<Arc<dyn RqlExecutor>>,

	pub(crate) dictionary_allocators: Option<DictionaryAllocatorRegistry>,

	poison_cause: Option<Diagnostic>,
}

#[derive(Clone, Copy, PartialEq)]
enum TransactionState {
	Active,
	Committed,
	RolledBack,
	Poisoned,
}

impl AdminTransaction {
	#[instrument(name = "transaction::admin::new", level = "trace", skip_all)]
	pub fn new(
		cmd: MultiWriteTransaction,
		single: SingleTransaction,
		event_bus: EventBus,
		interceptors: Interceptors,
		context: Arc<TransactionContext>,
	) -> Self {
		let multi = cmd.engine.clone();
		let txn_id = cmd.id();
		Self {
			cmd: Some(cmd),
			multi,
			single,
			state: TransactionState::Active,
			event_bus,
			interceptors,
			changes: TransactionalCatalogChanges::new(txn_id),
			row_changes: Vec::new(),
			accumulator: ChangeAccumulator::new(),
			context,
			executor: None,
			dictionary_allocators: None,
			poison_cause: None,
		}
	}

	pub fn context(&self) -> &Arc<TransactionContext> {
		&self.context
	}

	pub(crate) fn set_context(&mut self, context: Arc<TransactionContext>) {
		self.context = context;
	}

	pub fn set_executor(&mut self, executor: Arc<dyn RqlExecutor>) {
		self.executor = Some(executor);
	}

	pub fn set_dictionary_allocators(&mut self, registry: DictionaryAllocatorRegistry) {
		self.dictionary_allocators = Some(registry);
	}

	pub fn dictionary_allocators(&self) -> Option<DictionaryAllocatorRegistry> {
		self.dictionary_allocators.clone()
	}

	pub fn rql(&mut self, rql: &str, params: Params) -> ExecutionResult {
		if let Err(e) = self.check_active() {
			return ExecutionResult {
				frames: vec![],
				named_system_columns: vec![],
				error: Some(e),
				origin: Some(ErrorOrigin::Statement),
				metrics: Default::default(),
			};
		}
		let executor = self.executor.clone().expect("RqlExecutor not set");
		let result = executor.rql(&mut Transaction::Admin(self), rql, params);
		if let Some(ref e) = result.error {
			self.poison(*e.0.clone());
		}
		result
	}

	#[instrument(name = "transaction::admin::event_bus", level = "trace", skip(self))]
	pub fn event_bus(&self) -> &EventBus {
		&self.event_bus
	}

	pub(crate) fn check_active(&self) -> Result<(), ValueError> {
		match self.state {
			TransactionState::Active => Ok(()),
			TransactionState::Committed => Err(TransactionError::AlreadyCommitted.into()),
			TransactionState::RolledBack => Err(TransactionError::AlreadyRolledBack.into()),
			TransactionState::Poisoned => Err(TransactionError::Poisoned {
				cause: Box::new(self.poison_cause.clone().unwrap()),
			}
			.into()),
		}
	}

	pub(crate) fn poison(&mut self, cause: Diagnostic) {
		self.state = TransactionState::Poisoned;
		self.poison_cause = Some(cause);
	}

	pub(crate) fn unpoison(&mut self) {
		self.state = TransactionState::Active;
		self.poison_cause = None;
	}

	#[instrument(name = "transaction::admin::commit", level = "debug", skip(self))]
	pub fn commit(&mut self) -> Result<CommitVersion, ValueError> {
		self.check_active()?;
		self.finalize_commit()
	}

	fn finalize_commit(&mut self) -> Result<CommitVersion, ValueError> {
		reifydb_assertions! {
			let state_ok = self.state == TransactionState::Active;
			assert!(
				state_ok,
				"finalize_commit must run only on an Active transaction (commit() gates it via check_active); \
				 finalizing a {:?} transaction would re-take an already-consumed command or double-commit, \
				 corrupting the multi-version store",
				match self.state {
					TransactionState::Active => "Active",
					TransactionState::Committed => "Committed",
					TransactionState::RolledBack => "RolledBack",
					TransactionState::Poisoned => "Poisoned",
				}
			);
		}
		self.accumulator.clear();
		let Some(mut multi) = self.cmd.take() else {
			unreachable!("Transaction state inconsistency")
		};
		self.state = TransactionState::Committed;
		let (changes, row_changes) = self.take_catalog_and_row_changes();
		let version = self.commit_and_run_post_commit(&mut multi, changes, row_changes)?;
		Ok(version)
	}

	#[inline]
	fn take_catalog_and_row_changes(&mut self) -> (TransactionalCatalogChanges, Vec<RowChange>) {
		(take(&mut self.changes), take(&mut self.row_changes))
	}

	#[inline]
	fn commit_and_run_post_commit(
		&mut self,
		multi: &mut MultiWriteTransaction,
		changes: TransactionalCatalogChanges,
		row_changes: Vec<RowChange>,
	) -> Result<CommitVersion, ValueError> {
		let id = multi.id();
		let pre_publish = self.interceptors.pre_publish.clone();
		let event_bus = self.event_bus.clone();
		let catalog_changed = changes.has_catalog_changes();
		let changes = Arc::new(changes);
		let filled = changes.clone();
		let version = multi.commit_before_visible(move |version| {
			if let Err(err) = pre_publish.execute(PrePublishContext::new(id, version, &filled)) {
				panic!("catalog cache fill for committed version {} failed: {}", version.0, err);
			}
			if version.0 == 0 {
				reifydb_assertions! {
					assert!(
						!catalog_changed,
						"an admin transaction with tracked catalog changes reached the pre-publish \
						 step with commit version 0; version 0 means nothing was written, so the \
						 catalog change would never reach a reader or flush the plan cache"
					);
				}
			} else if catalog_changed {
				let payloads = filled
					.source
					.iter()
					.filter_map(|change| match (change.op, &change.post) {
						(OperationType::Create, Some(source)) => {
							Some(CatalogChangedEventPayload::SourceCreated {
								source: source.clone(),
							})
						}
						_ => None,
					})
					.collect();
				event_bus.emit(CatalogChangedEvent::new(version, payloads));
			}
		})?;
		let changes =
			Arc::into_inner(changes).expect("the publish step must be dropped once the commit returns");
		let _self_lease = multi.take_self_lease();
		if let Err(err) = self.remove_dropped_dictionaries(&changes) {
			if version == CommitVersion(0) {
				return Err(err);
			}
			panic!("dictionary cleanup failed for committed version {}: {err}", version.0);
		}
		if let Err(err) = self.remove_dropped_queues(&changes) {
			if version == CommitVersion(0) {
				return Err(err);
			}
			panic!("queue cleanup failed for committed version {}: {err}", version.0);
		}
		if let Err(err) =
			self.interceptors.post_commit.execute(PostCommitContext::new(id, version, changes, row_changes))
		{
			if version == CommitVersion(0) {
				return Err(err);
			}
			panic!("post-commit hook failed for committed version {}: {err}", version.0);
		}
		Ok(version)
	}

	fn remove_dropped_dictionaries(&self, changes: &TransactionalCatalogChanges) -> Result<(), ValueError> {
		for change in &changes.dictionary {
			let (Some(dictionary), None) = (&change.pre, &change.post) else {
				continue;
			};
			if let Some(registry) = &self.dictionary_allocators {
				registry.begin_drop(dictionary.id);
			}
			remove_dictionary_entries(&self.context, &self.single, dictionary.id)?;
			if let Some(registry) = &self.dictionary_allocators {
				registry.evict(dictionary.id);
			}
		}
		Ok(())
	}

	fn remove_dropped_queues(&self, changes: &TransactionalCatalogChanges) -> Result<(), ValueError> {
		for change in &changes.queue {
			let (Some(queue), None) = (&change.pre, &change.post) else {
				continue;
			};
			remove_queue_scheduling_state(&self.context, &self.single, queue.id)?;
		}
		Ok(())
	}

	#[instrument(name = "transaction::admin::rollback", level = "debug", skip(self))]
	pub fn rollback(&mut self) -> Result<(), ValueError> {
		self.check_active()?;
		if let Some(mut multi) = self.cmd.take() {
			self.state = TransactionState::RolledBack;
			multi.rollback()
		} else {
			unreachable!("Transaction state inconsistency")
		}
	}

	#[instrument(name = "transaction::admin::with_single_command", level = "trace", skip(self, keys, f))]
	pub fn with_single_command<'a, I, F, R>(&self, keys: I, f: F) -> Result<R, ValueError>
	where
		I: IntoIterator<Item = &'a EncodedKey> + Send,
		F: FnOnce(&mut SingleWriteTransaction<'_>) -> Result<R, ValueError> + Send,
		R: Send,
	{
		self.check_active()?;
		self.single.with_command(&self.context, keys, f)
	}

	#[instrument(name = "transaction::admin::begin_single_query", level = "trace", skip(self, keys))]
	pub fn begin_single_query<'a, I>(&self, keys: I) -> Result<SingleReadTransaction<'_>, ValueError>
	where
		I: IntoIterator<Item = &'a EncodedKey>,
	{
		self.check_active()?;
		self.single.begin_query(&self.context, keys)
	}

	#[instrument(name = "transaction::admin::begin_single_command", level = "trace", skip(self, keys))]
	pub fn begin_single_command<'a, I>(&self, keys: I) -> Result<SingleWriteTransaction<'_>, ValueError>
	where
		I: IntoIterator<Item = &'a EncodedKey>,
	{
		self.check_active()?;
		self.single.begin_command(&self.context, keys)
	}

	pub fn track_row_change(&mut self, changes: &[RowChange]) {
		self.row_changes.extend_from_slice(changes);
	}

	pub fn track_flow_change(&mut self, change: Change) {
		if let ChangeOrigin::Object(id) = change.origin {
			for diff in change.diffs {
				self.accumulator.track(id, diff);
			}
		}
	}

	pub fn wants_flow_diff(&self, object: ObjectId) -> bool {
		self.accumulator.wants(object)
	}

	pub fn touch_flow_object(&mut self, object: ObjectId) {
		self.accumulator.touch(object)
	}

	pub fn invalidate_flow_diff_need(&mut self) {
		self.accumulator.invalidate_need()
	}

	#[inline]
	pub fn version(&self) -> CommitVersion {
		self.cmd.as_ref().unwrap().version()
	}

	#[inline]
	pub fn id(&self) -> TransactionId {
		self.cmd.as_ref().unwrap().id()
	}
}

impl TransactionalChanges for AdminTransaction {}

impl Drop for AdminTransaction {
	fn drop(&mut self) {
		if let Some(mut multi) = self.cmd.take()
			&& (self.state == TransactionState::Active || self.state == TransactionState::Poisoned)
		{
			let _ = multi.rollback();
		}
	}
}
