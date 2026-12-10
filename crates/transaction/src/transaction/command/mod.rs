// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem::take, sync::Arc};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	common::CommitVersion,
	event::EventBus,
	execution::ExecutionResult,
	interface::{
		catalog::object::ObjectId,
		change::{Change, ChangeOrigin},
	},
	marker::MarkerSink,
	util::ioc::IocContainer,
};
use reifydb_runtime::context::{
	clock::{Clock, Instant},
	transaction::TransactionContext,
};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	params::Params,
	reifydb_assertions,
};
use tracing::instrument;

#[cfg(feature = "testing")]
use crate::counting::OpCounts;
use crate::{
	TransactionId,
	accumulator::ChangeAccumulator,
	change::{RowChange, TransactionalCatalogChanges},
	commit::Committed,
	dictionary::DictionaryAllocatorRegistry,
	error::TransactionError,
	interceptor::{interceptors::Interceptors, transaction::PostCommitContext},
	marker::PendingMarkers,
	multi::{
		lease::VersionLeaseGuard,
		transaction::{MultiTransaction, write::MultiWriteTransaction},
	},
	single::{SingleTransaction, read::SingleReadTransaction, write::SingleWriteTransaction},
	transaction::{RqlExecutor, Transaction},
};

pub(crate) mod data;
pub(crate) mod interceptors;

pub struct CommandTransaction {
	pub multi: MultiTransaction,
	pub single: SingleTransaction,
	state: TransactionState,

	pub cmd: Option<MultiWriteTransaction>,
	pub event_bus: EventBus,

	pub(crate) row_changes: Vec<RowChange>,
	pub(crate) interceptors: Interceptors,

	pub(crate) accumulator: ChangeAccumulator,

	context: Arc<TransactionContext>,

	pub(crate) executor: Option<Arc<dyn RqlExecutor>>,

	pub(crate) dictionary_allocators: Option<DictionaryAllocatorRegistry>,

	poison_cause: Option<Diagnostic>,

	marker_source: Option<(IocContainer, Clock)>,

	pending_markers: Option<Box<PendingMarkers>>,

	#[cfg(feature = "testing")]
	committed_op_counts: OpCounts,
}

#[derive(Clone, Copy, PartialEq)]
enum TransactionState {
	Active,
	Committed,
	RolledBack,
	Poisoned,
}

impl CommandTransaction {
	#[instrument(name = "transaction::command::new", level = "debug", skip_all)]
	pub fn new(
		cmd: MultiWriteTransaction,
		single: SingleTransaction,
		event_bus: EventBus,
		interceptors: Interceptors,
		context: Arc<TransactionContext>,
	) -> Self {
		let multi = cmd.engine.clone();
		Self {
			cmd: Some(cmd),
			multi,
			single,
			state: TransactionState::Active,
			event_bus,
			interceptors,
			row_changes: Vec::new(),
			accumulator: ChangeAccumulator::new(),
			context,
			executor: None,
			dictionary_allocators: None,
			poison_cause: None,
			marker_source: None,
			pending_markers: None,
			#[cfg(feature = "testing")]
			committed_op_counts: OpCounts::default(),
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

	pub fn set_marker_source(&mut self, ioc: IocContainer, clock: Clock) {
		self.marker_source = Some((ioc, clock));
	}

	pub fn attach_marker(&mut self, t0s: Arc<[Instant]>) -> Result<(), ValueError> {
		self.check_active()?;
		let Some(pending) = self.pending_markers_mut() else {
			return Ok(());
		};
		let attached = pending.attach_writer(t0s);
		self.poison_on_marker_error(attached)
	}

	fn pending_markers_mut(&mut self) -> Option<&mut PendingMarkers> {
		if self.pending_markers.is_none() {
			let (ioc, clock) = self.marker_source.as_ref()?;
			let sink = ioc.try_resolve::<Arc<dyn MarkerSink>>()?;
			self.pending_markers = Some(Box::new(PendingMarkers::new(sink, clock.clone())));
		}
		self.pending_markers.as_deref_mut()
	}

	fn poison_on_marker_error(&mut self, attached: Result<(), TransactionError>) -> Result<(), ValueError> {
		attached.map_err(|err| {
			let err = ValueError::from(err);
			self.poison(*err.0.clone());
			err
		})
	}

	pub fn rql(&mut self, rql: &str, params: Params) -> ExecutionResult {
		if let Err(e) = self.check_active() {
			return ExecutionResult {
				frames: vec![],
				named_system_columns: vec![],
				error: Some(e),
				metrics: Default::default(),
			};
		}
		let executor = self.executor.clone().expect("RqlExecutor not set");
		let result = executor.rql(&mut Transaction::Command(self), rql, params);
		if let Some(ref e) = result.error {
			self.poison(*e.0.clone());
		}
		result
	}

	#[instrument(name = "transaction::command::event_bus", level = "trace", skip(self))]
	pub fn event_bus(&self) -> &EventBus {
		&self.event_bus
	}

	fn check_active(&self) -> Result<(), ValueError> {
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

	#[instrument(name = "transaction::command::commit", level = "debug", skip(self))]
	pub fn commit(&mut self) -> Result<CommitVersion, ValueError> {
		self.check_active()?;
		let markers = self.pending_markers.take();
		let (mut multi, row_changes) = self.take_for_commit();
		let version = match markers {
			None => multi.commit()?,
			Some(markers) => multi.commit_with(|version| markers.insert_into_sink(version))?,
		};
		self.finish_commit(multi, row_changes, version)?;
		Ok(version)
	}

	fn take_for_commit(&mut self) -> (MultiWriteTransaction, Vec<RowChange>) {
		let Some(multi) = self.cmd.take() else {
			unreachable!("Transaction state inconsistency")
		};
		reifydb_assertions! {
			assert!(
				self.state == TransactionState::Active,
				"take_for_commit entered in non-Active state; commit()/commit_unchecked() must \
				 pass check_active() first, otherwise this double-commits or commits a \
				 rolled-back/poisoned transaction"
			);
		}
		self.accumulator.clear();
		self.state = TransactionState::Committed;
		let row_changes = take(&mut self.row_changes);
		(multi, row_changes)
	}

	#[inline]
	fn finish_commit(
		&mut self,
		mut multi: MultiWriteTransaction,
		row_changes: Vec<RowChange>,
		version: CommitVersion,
	) -> Result<(), ValueError> {
		let changes = TransactionalCatalogChanges::default();
		#[cfg(feature = "testing")]
		{
			self.committed_op_counts = multi.op_counts.clone();
		}
		let self_lease = multi.take_self_lease();
		self.run_post_commit(PostCommitContext::new(multi.id(), version, changes, row_changes))?;
		release_multi(self_lease, multi);
		Ok(())
	}

	#[instrument(name = "transaction::command::post_commit", level = "trace", skip_all)]
	fn run_post_commit(&self, ctx: PostCommitContext) -> Result<(), ValueError> {
		self.interceptors.post_commit.execute(ctx)
	}

	pub fn execute_bulk_unchecked<F, R>(&mut self, body: F) -> Result<R, ValueError>
	where
		F: FnOnce(&mut CommandTransaction) -> Result<R, ValueError>,
	{
		self.track_partition_writes_only()?;
		let r = match body(self) {
			Ok(r) => r,
			Err(e) => {
				let _ = self.rollback();
				return Err(e);
			}
		};
		self.commit_unchecked()?;
		Ok(r)
	}

	#[instrument(name = "transaction::command::commit_unchecked", level = "debug", skip(self))]
	pub fn commit_unchecked(&mut self) -> Result<Committed, ValueError> {
		self.check_active()?;
		let markers = self.pending_markers.take();
		let (mut multi, row_changes) = self.take_for_commit();
		let committed = match markers {
			None => multi.commit_unchecked()?,
			Some(markers) => multi.commit_unchecked_with(|version| markers.insert_into_sink(version))?,
		};
		self.finish_commit(multi, row_changes, committed.version)?;
		Ok(committed)
	}

	#[instrument(name = "transaction::command::rollback", level = "debug", skip(self))]
	pub fn rollback(&mut self) -> Result<(), ValueError> {
		self.check_active()?;
		if let Some(mut multi) = self.cmd.take() {
			self.state = TransactionState::RolledBack;
			multi.rollback()
		} else {
			unreachable!("Transaction state inconsistency")
		}
	}

	#[instrument(name = "transaction::command::with_single_command", level = "trace", skip(self, keys, f))]
	pub fn with_single_command<'a, I, F, R>(&self, keys: I, f: F) -> Result<R, ValueError>
	where
		I: IntoIterator<Item = &'a EncodedKey> + Send,
		F: FnOnce(&mut SingleWriteTransaction<'_>) -> Result<R, ValueError> + Send,
		R: Send,
	{
		self.check_active()?;
		self.single.with_command(&self.context, keys, f)
	}

	#[instrument(name = "transaction::command::begin_single_query", level = "trace", skip(self, keys))]
	pub fn begin_single_query<'a, I>(&self, keys: I) -> Result<SingleReadTransaction<'_>, ValueError>
	where
		I: IntoIterator<Item = &'a EncodedKey>,
	{
		self.check_active()?;
		self.single.begin_query(&self.context, keys)
	}

	#[instrument(name = "transaction::command::begin_single_command", level = "trace", skip(self, keys))]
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

	#[inline]
	pub fn version(&self) -> CommitVersion {
		self.cmd.as_ref().unwrap().version()
	}

	#[inline]
	pub fn id(&self) -> TransactionId {
		self.cmd.as_ref().unwrap().id()
	}
}

#[instrument(name = "transaction::command::release_multi", level = "trace", skip_all)]
fn release_multi(self_lease: Option<VersionLeaseGuard>, multi: MultiWriteTransaction) {
	drop(self_lease);
	drop(multi);
}

impl Drop for CommandTransaction {
	fn drop(&mut self) {
		if let Some(mut multi) = self.cmd.take()
			&& (self.state == TransactionState::Active || self.state == TransactionState::Poisoned)
		{
			let _ = multi.rollback();
		}
	}
}
