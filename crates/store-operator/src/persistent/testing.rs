// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	borrow::Borrow,
	slice,
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::pod::EncodedPodRow,
};
use reifydb_core::{
	common::CommitVersion,
	interface::{
		catalog::flow::{FlowId, OperatorId},
		operator::FlowCheckpoint,
	},
	key::operator::state::{GroupStateKey, KeyspaceId, group::GroupId, mask::KeyspaceMask},
	metrics::collect::MetricsCollector,
};
use reifydb_sqlite::SqliteTempPathGuard;
use reifydb_wal::lsn::Lsn;

use crate::{
	error::StoreOperatorError,
	persistent::{Apply, Checkpoint, Enumerate, Fetch, Measure, Page, Persistent, PersistentTier},
	types::{FlushBatch, OperatorBatch},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyOutcome {
	Land,
	Partial(usize),
	Lost,
	Err(StoreOperatorError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadOutcome {
	Clean,
	Absent,
	Short(usize),
	Err(StoreOperatorError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Continue {
	Yes,
	Crash,
}

pub trait PersistentHooks: Send + Sync {
	fn on_get(&self, _operator: OperatorId, _key: &GroupStateKey) -> ReadOutcome {
		ReadOutcome::Clean
	}

	fn on_page(&self, _operator: OperatorId, _len: usize) -> ReadOutcome {
		ReadOutcome::Clean
	}

	fn on_apply(&self, _batch: &FlushBatch) -> ApplyOutcome {
		ApplyOutcome::Land
	}

	fn on_checkpoint(&self, _flow: FlowId) -> ApplyOutcome {
		ApplyOutcome::Land
	}

	fn on_checkpoint_remove(&self, _flow: FlowId) -> ApplyOutcome {
		ApplyOutcome::Land
	}

	fn on_drop(&self, _operator: OperatorId) -> ApplyOutcome {
		ApplyOutcome::Land
	}

	fn during_apply(&self, _batch: &FlushBatch) {}

	fn on_enumerate(&self) -> Result<(), StoreOperatorError> {
		Ok(())
	}

	fn on_measure(&self, _operator: OperatorId) -> Result<(), StoreOperatorError> {
		Ok(())
	}

	fn on_call(&self, _call: u64) -> Continue {
		Continue::Yes
	}
}

pub struct NoFaults;

impl PersistentHooks for NoFaults {}

#[derive(Clone)]
pub struct TestingSqlite {
	tier: PersistentTier,
	_guard: Arc<SqliteTempPathGuard>,
}

impl TestingSqlite {
	pub fn new() -> Self {
		let (tier, guard) = PersistentTier::sqlite_in_memory();
		Self {
			tier,
			_guard: Arc::new(guard),
		}
	}

	pub fn tier(&self) -> &PersistentTier {
		&self.tier
	}
}

impl Persistent for TestingSqlite {
	fn metrics_collectors(&self) -> Vec<Arc<dyn MetricsCollector>> {
		Persistent::metrics_collectors(&self.tier)
	}
}

impl Fetch for TestingSqlite {
	fn get<Q: Borrow<GroupStateKey>>(
		&self,
		operator: OperatorId,
		keys: &[Q],
	) -> Result<Vec<Option<EncodedPodRow>>, StoreOperatorError> {
		Fetch::get(&self.tier, operator, keys)
	}
}

impl Page for TestingSqlite {
	fn range_batch(
		&self,
		operator: OperatorId,
		range: EncodedKeyRange,
		batch: u64,
		occupied: KeyspaceMask,
	) -> Result<OperatorBatch, StoreOperatorError> {
		Page::range_batch(&self.tier, operator, range, batch, occupied)
	}

	fn last_batch(
		&self,
		operator: OperatorId,
		range: EncodedKeyRange,
		batch: u64,
		occupied: KeyspaceMask,
	) -> Result<OperatorBatch, StoreOperatorError> {
		Page::last_batch(&self.tier, operator, range, batch, occupied)
	}

	fn group_page_after(
		&self,
		operator: OperatorId,
		groups: &[GroupId],
		after: Option<&EncodedKey>,
		batch: u64,
		mask: KeyspaceMask,
	) -> Result<OperatorBatch, StoreOperatorError> {
		Page::group_page_after(&self.tier, operator, groups, after, batch, mask)
	}
}

impl Measure for TestingSqlite {
	fn state_exists<Q: Borrow<GroupStateKey>>(
		&self,
		operator: OperatorId,
		keys: &[Q],
	) -> Result<Vec<bool>, StoreOperatorError> {
		Measure::state_exists(&self.tier, operator, keys)
	}
}

impl Enumerate for TestingSqlite {
	fn operators(&self) -> Result<Vec<OperatorId>, StoreOperatorError> {
		Enumerate::operators(&self.tier)
	}

	fn keyspaces(&self, operator: OperatorId) -> Result<Vec<KeyspaceId>, StoreOperatorError> {
		Enumerate::keyspaces(&self.tier, operator)
	}
}

impl Checkpoint for TestingSqlite {
	fn checkpoint_get(&self, flow: FlowId) -> Result<Option<FlowCheckpoint>, StoreOperatorError> {
		Checkpoint::checkpoint_get(&self.tier, flow)
	}

	fn checkpoint_set(&self, flow: FlowId, checkpoint: FlowCheckpoint) -> Result<(), StoreOperatorError> {
		Checkpoint::checkpoint_set(&self.tier, flow, checkpoint)
	}

	fn checkpoint_remove(&self, flow: FlowId) -> Result<(), StoreOperatorError> {
		Checkpoint::checkpoint_remove(&self.tier, flow)
	}

	fn lowest_checkpoint(&self) -> Result<Option<CommitVersion>, StoreOperatorError> {
		Checkpoint::lowest_checkpoint(&self.tier)
	}

	fn lowest_checkpoint_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError> {
		Checkpoint::lowest_checkpoint_lsn(&self.tier)
	}

	fn checkpoint_list(&self) -> Result<Vec<FlowId>, StoreOperatorError> {
		Checkpoint::checkpoint_list(&self.tier)
	}
}

impl Apply for TestingSqlite {
	fn apply(&self, batch: &FlushBatch) -> Result<(), StoreOperatorError> {
		Apply::apply(&self.tier, batch)
	}

	fn drop_operator(&self, operator: OperatorId) -> Result<(), StoreOperatorError> {
		Apply::drop_operator(&self.tier, operator)
	}
}

struct Inner {
	durable: TestingSqlite,
	hooks: Arc<dyn PersistentHooks>,
	calls: AtomicU64,
}

#[derive(Clone)]
pub struct TestingPersistent(Arc<Inner>);

impl TestingPersistent {
	pub fn new(hooks: Arc<dyn PersistentHooks>) -> Self {
		Self::over(TestingSqlite::new(), hooks)
	}

	pub fn state_keys_after(
		&self,
		operator: OperatorId,
		keyspace: KeyspaceId,
		after: Option<&EncodedKey>,
		limit: u64,
	) -> Result<Vec<EncodedKey>, StoreOperatorError> {
		self.0.durable.tier().state_keys_after(operator, keyspace, after, limit)
	}

	pub fn over(durable: TestingSqlite, hooks: Arc<dyn PersistentHooks>) -> Self {
		Self(Arc::new(Inner {
			durable,
			hooks,
			calls: AtomicU64::new(0),
		}))
	}

	pub fn durable(&self) -> &TestingSqlite {
		&self.0.durable
	}

	pub fn calls(&self) -> u64 {
		self.0.calls.load(Ordering::SeqCst)
	}

	fn call(&self) {
		let call = self.0.calls.fetch_add(1, Ordering::SeqCst) + 1;
		if self.0.hooks.on_call(call) == Continue::Crash {
			panic!("simulated crash at call {call}");
		}
	}
}

fn shorten(mut batch: OperatorBatch, outcome: ReadOutcome) -> Result<OperatorBatch, StoreOperatorError> {
	match outcome {
		ReadOutcome::Clean => Ok(batch),
		ReadOutcome::Absent => Ok(OperatorBatch::empty()),
		ReadOutcome::Short(len) => {
			batch.items.truncate(len);
			batch.has_more = true;
			Ok(batch)
		}
		ReadOutcome::Err(error) => Err(error),
	}
}

impl Persistent for TestingPersistent {
	fn metrics_collectors(&self) -> Vec<Arc<dyn MetricsCollector>> {
		self.0.durable.metrics_collectors()
	}
}

impl Fetch for TestingPersistent {
	fn get<Q: Borrow<GroupStateKey>>(
		&self,
		operator: OperatorId,
		keys: &[Q],
	) -> Result<Vec<Option<EncodedPodRow>>, StoreOperatorError> {
		self.call();
		keys.iter()
			.map(|key| {
				self.call();
				match self.0.hooks.on_get(operator, key.borrow()) {
					ReadOutcome::Clean => {
						Ok(self.0.durable.get(operator, slice::from_ref(key))?.pop().flatten())
					}
					ReadOutcome::Absent | ReadOutcome::Short(_) => Ok(None),
					ReadOutcome::Err(error) => Err(error),
				}
			})
			.collect()
	}
}

impl Page for TestingPersistent {
	fn range_batch(
		&self,
		operator: OperatorId,
		range: EncodedKeyRange,
		batch: u64,
		occupied: KeyspaceMask,
	) -> Result<OperatorBatch, StoreOperatorError> {
		self.call();
		let page = self.0.durable.range_batch(operator, range, batch, occupied)?;
		let outcome = self.0.hooks.on_page(operator, page.items.len());
		shorten(page, outcome)
	}

	fn last_batch(
		&self,
		operator: OperatorId,
		range: EncodedKeyRange,
		batch: u64,
		occupied: KeyspaceMask,
	) -> Result<OperatorBatch, StoreOperatorError> {
		self.call();
		let page = self.0.durable.last_batch(operator, range, batch, occupied)?;
		let outcome = self.0.hooks.on_page(operator, page.items.len());
		shorten(page, outcome)
	}

	fn group_page_after(
		&self,
		operator: OperatorId,
		groups: &[GroupId],
		after: Option<&EncodedKey>,
		batch: u64,
		mask: KeyspaceMask,
	) -> Result<OperatorBatch, StoreOperatorError> {
		self.call();
		let page = self.0.durable.group_page_after(operator, groups, after, batch, mask)?;
		let outcome = self.0.hooks.on_page(operator, page.items.len());
		shorten(page, outcome)
	}
}

impl Measure for TestingPersistent {
	fn state_exists<Q: Borrow<GroupStateKey>>(
		&self,
		operator: OperatorId,
		keys: &[Q],
	) -> Result<Vec<bool>, StoreOperatorError> {
		self.call();
		self.0.hooks.on_measure(operator)?;
		self.0.durable.state_exists(operator, keys)
	}
}

impl Enumerate for TestingPersistent {
	fn operators(&self) -> Result<Vec<OperatorId>, StoreOperatorError> {
		self.call();
		self.0.hooks.on_enumerate()?;
		self.0.durable.operators()
	}

	fn keyspaces(&self, operator: OperatorId) -> Result<Vec<KeyspaceId>, StoreOperatorError> {
		self.call();
		self.0.hooks.on_enumerate()?;
		self.0.durable.keyspaces(operator)
	}
}

impl Checkpoint for TestingPersistent {
	fn checkpoint_get(&self, flow: FlowId) -> Result<Option<FlowCheckpoint>, StoreOperatorError> {
		self.call();
		self.0.durable.checkpoint_get(flow)
	}

	fn checkpoint_set(&self, flow: FlowId, checkpoint: FlowCheckpoint) -> Result<(), StoreOperatorError> {
		self.call();
		match self.0.hooks.on_checkpoint(flow) {
			ApplyOutcome::Land => self.0.durable.checkpoint_set(flow, checkpoint),
			ApplyOutcome::Partial(_) | ApplyOutcome::Lost => Ok(()),
			ApplyOutcome::Err(error) => Err(error),
		}
	}

	fn checkpoint_remove(&self, flow: FlowId) -> Result<(), StoreOperatorError> {
		self.call();
		match self.0.hooks.on_checkpoint_remove(flow) {
			ApplyOutcome::Land => self.0.durable.checkpoint_remove(flow),
			ApplyOutcome::Partial(_) | ApplyOutcome::Lost => Ok(()),
			ApplyOutcome::Err(error) => Err(error),
		}
	}

	fn lowest_checkpoint(&self) -> Result<Option<CommitVersion>, StoreOperatorError> {
		self.call();
		self.0.durable.lowest_checkpoint()
	}

	fn lowest_checkpoint_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError> {
		self.call();
		self.0.durable.lowest_checkpoint_lsn()
	}

	fn checkpoint_list(&self) -> Result<Vec<FlowId>, StoreOperatorError> {
		self.call();
		self.0.durable.checkpoint_list()
	}
}

impl Apply for TestingPersistent {
	fn apply(&self, batch: &FlushBatch) -> Result<(), StoreOperatorError> {
		self.call();
		let applied = match self.0.hooks.on_apply(batch) {
			ApplyOutcome::Land => self.0.durable.apply(batch),
			ApplyOutcome::Partial(len) => {
				let torn = FlushBatch {
					writes: batch.writes.iter().take(len).cloned().collect(),
					checkpoints: Default::default(),
					drops: Vec::new(),
					forgotten: Vec::new(),
					operator_queues: Vec::new(),
					bytes: batch.bytes,
					through: None,
				};
				self.0.durable.apply(&torn)
			}
			ApplyOutcome::Lost => Ok(()),
			ApplyOutcome::Err(error) => Err(error),
		};
		self.0.hooks.during_apply(batch);
		applied
	}

	fn drop_operator(&self, operator: OperatorId) -> Result<(), StoreOperatorError> {
		self.call();
		match self.0.hooks.on_drop(operator) {
			ApplyOutcome::Land => self.0.durable.drop_operator(operator),
			ApplyOutcome::Partial(_) | ApplyOutcome::Lost => Ok(()),
			ApplyOutcome::Err(error) => Err(error),
		}
	}
}
