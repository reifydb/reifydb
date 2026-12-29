// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet, HashMap},
	marker::PhantomData,
	ops::{Bound, Index},
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, layout::RowLayout, operator::state::decode, pod::EncodedPodRow},
};
use reifydb_flow_async::{
	operator::{
		HostOperator,
		apply::{ApplyOperator, output_layout_of, without_omitted_dictionaries},
	},
	timer::{timers_per_scan::TimersPerScan, wheel::TimerWheel},
	transaction::{
		FlowTransaction,
		operator_queue::{OperatorQueueExtension, TxnOperatorQueues},
	},
};
use reifydb_flow_window::{engine::tumbling::TumblingIndexEntry, timer::Timer};
use reifydb_model::{
	actors::pending::{Pending, PendingWrite},
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diffs},
	},
	key::operator::{
		keyspace::timer::TimerWheelKey,
		state::{KeyspaceId, OperatorStateKey, group::GroupId},
	},
	metrics::heap::OperatorSample,
	operator_with::ApplyWith,
	state::{operator_queue::OperatorQueueEntry, timer::TimerKind, typed::SuffixBytes},
};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{MountedOperator, OperatorMetadata},
};
use reifydb_value::{
	config::ExtensionParams,
	count::Count,
	error::ValueError,
	value::{Value, datetime::DateTime},
};

use crate::{
	chaos::operator::{event::Row, subject::Subject},
	sdk::{
		binding::Binding,
		builders::TestChangeBuilder,
		in_process::{
			counting::{Call, CountingHost, drop_host_only_calls},
			harness::{
				builder::InProcessOperatorHarnessBuilder,
				members::{host_of, silent_member_output},
			},
			transaction::TestFlowTransaction,
		},
		laid::assert_change_declared_optional,
		output::single_change,
	},
};

pub mod builder;
mod members;

const ROUNDS_MAX: usize = 8192;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForgottenGroups {
	pub groups: Count,
	pub keys: Count,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArmedTimer {
	pub due: DateTime,
	pub kind: TimerKind,
	pub key: Vec<u8>,
}

pub struct InProcessOperatorHarness<C: MountedOperator + OperatorMetadata + 'static> {
	pub(crate) binding: Binding,
	pub(crate) operator: ApplyOperator,
	pub(crate) input_layout: Option<RowLayout>,
	pub(crate) txn: TestFlowTransaction,
	pub(crate) params: HashMap<String, Value>,
	pub(crate) with: ApplyWith,
	pub(crate) operator_id: OperatorId,
	pub(crate) history: Vec<Change>,
	pub(crate) calls: Option<Vec<Call>>,
	pub(crate) cell_closes: usize,
	pub(crate) _phantom: PhantomData<C>,
}

impl<C: MountedOperator + OperatorMetadata + 'static> InProcessOperatorHarness<C> {
	pub fn builder() -> InProcessOperatorHarnessBuilder<C> {
		InProcessOperatorHarnessBuilder::new()
	}

	pub(crate) fn mount_operator(
		binding: Binding,
		operator_id: OperatorId,
		params: &HashMap<String, Value>,
		with: &ApplyWith,
		input: Option<&RowLayout>,
	) -> Result<ApplyOperator, SdkError> {
		let mounted =
			binding.operator::<C>(operator_id, &ExtensionParams::new("operator", params.clone()), with)?;
		let declared = mounted.output_layout()?.map(|layout| layout.user_layout()).transpose()?;
		let sources = match input {
			Some(_) => mounted.output_dictionaries(),
			None => Vec::new(),
		};
		let layout = output_layout_of(input.map(RowLayout::user_layout).transpose()?, declared, &sources)?;
		let layout = without_omitted_dictionaries(layout, &mounted.omitted_dictionaries())?;
		Ok(ApplyOperator::new(layout, operator_id, mounted, with)?
			.with_input_layout(input.cloned())
			.with_bound_layouts()?)
	}

	pub fn apply(&mut self, input: Change) -> Result<Change, SdkError> {
		let version = input.version;
		let output = single_change(self.run(input)?, self.operator_id, version)?;
		if let Some(layout) = HostOperator::output_layout(&self.operator)? {
			assert_change_declared_optional(&layout, &output);
		}
		self.history.push(output.clone());
		Ok(output)
	}

	pub fn fire_timer(&mut self, due: DateTime, kind: TimerKind, key: &[u8]) -> Result<(), SdkError> {
		self.on_timer(due, kind, key)?;
		Ok(())
	}

	pub fn on_timer(&mut self, at: DateTime, kind: TimerKind, key: &[u8]) -> Result<Option<Change>, SdkError> {
		let host = host_of(&mut self.txn, &self.operator, self.operator_id);
		let timer = Timer {
			due: at,
			kind,
			key: EncodedKey::new(key),
		};
		let output = match self.calls.as_mut() {
			Some(calls) => {
				let output = self.operator.on_timer(&mut CountingHost::new(host, calls), timer);
				drop_host_only_calls(calls);
				output?
			}
			None => self.operator.on_timer(&mut { host }, timer)?,
		};
		let version = ChangeVersion::from(self.version());
		let output = output.filter(|output| !silent_member_output(&self.operator, output));
		let output = output.map(|output| single_change(output, self.operator_id, version)).transpose()?;
		if let Some(change) = &output {
			self.history.push(change.clone());
		}
		Ok(output)
	}

	pub fn armed_timers(&mut self) -> Vec<ArmedTimer> {
		self.txn.operator_queue_peek(
			self.operator_id,
			KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL,
			Bound::Unbounded,
			usize::MAX,
		)
		.into_iter()
		.map(|(key, _)| {
			let wheel = TimerWheelKey::from_suffix_bytes(key.as_slice())
				.expect("a wheel entry must decode as a wheel key");
			let key = wheel.key.0.as_bytes().to_vec();
			ArmedTimer {
				due: wheel.due.0,
				kind: wheel.kind.0,
				key,
			}
		})
		.collect()
	}

	pub fn seal_members(&mut self) -> BTreeSet<GroupId> {
		self.txn.operator_queue_peek(
			self.operator_id,
			KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL,
			Bound::Unbounded,
			usize::MAX,
		)
		.into_iter()
		.flat_map(|(_, row)| {
			decode::<TumblingIndexEntry>(&row).expect("tumbling seal row decodes").groups().to_vec()
		})
		.collect()
	}

	pub fn operator_queue_len(&mut self, queue: KeyspaceId) -> usize {
		self.txn.operator_queue_peek(self.operator_id, queue, Bound::Unbounded, usize::MAX).len()
	}

	pub fn set_flow_watermark(&mut self, at: DateTime) {
		let flow_watermark = self.txn.flow_watermark().map_or(at, |current| current.max(at));
		self.txn.set_flow_watermark(flow_watermark);
	}

	pub fn cell_closes(&self) -> usize {
		self.cell_closes
	}

	pub fn advance_flow_watermark(&mut self, at: DateTime) -> Result<usize, SdkError> {
		let flow_watermark = self.txn.flow_watermark().map_or(at, |current| current.max(at));
		self.txn.set_flow_watermark(flow_watermark);
		let mut fired = 0usize;
		for _ in 0..ROUNDS_MAX {
			let due =
				TimerWheel::pop_due(self.operator_id, &mut self.txn, at, TimersPerScan::MAX.timers())?;
			if due.is_empty() {
				return Ok(fired);
			}
			for timer in due {
				self.fire_timer(timer.due, timer.kind, timer.key.as_slice())?;
				fired += 1;
				self.cell_closes += usize::from(timer.kind == TimerKind::CellClose);
			}
		}
		panic!("advance_flow_watermark kept finding due timers after {ROUNDS_MAX} rounds; an operator is \
			 re-arming at or below the flow watermark it was just woken for, which would spin the real \
			 wheel too")
	}

	pub fn forget_groups(&mut self, groups: &[GroupId]) -> ForgottenGroups {
		let removed = self.erase_group_state(groups, |_| true);
		Self::forgotten(groups, removed)
	}

	pub fn forget_group_data(&mut self, groups: &[GroupId]) -> ForgottenGroups {
		let removed = self.erase_group_state(groups, |keyspace| keyspace.is_data());
		Self::forgotten(groups, removed)
	}

	pub fn forget_group_identity(&mut self, groups: &[GroupId]) -> ForgottenGroups {
		let removed = self.erase_group_state(groups, |keyspace| keyspace.is_identity());
		Self::forgotten(groups, removed)
	}

	fn forgotten(groups: &[GroupId], removed: usize) -> ForgottenGroups {
		ForgottenGroups {
			groups: Count::new(groups.len() as u64),
			keys: Count::new(removed as u64),
		}
	}

	fn erase_group_state(&mut self, groups: &[GroupId], erase: impl Fn(KeyspaceId) -> bool) -> usize {
		let erased: Vec<EncodedKey> =
			self.txn.pending()
				.iter_sorted()
				.filter(|(_, write)| matches!(write, PendingWrite::Set(_)))
				.filter_map(|(key, _)| {
					let decoded = OperatorStateKey::decode(key)?;
					let doomed = decoded.operator == self.operator_id
						&& !decoded.group.is_root() && groups.contains(&decoded.group)
						&& erase(decoded.keyspace);
					doomed.then(|| key.clone())
				})
				.collect();
		let pending = self.txn.pending_mut();
		for key in &erased {
			pending.remove_silent(key.clone());
		}
		erased.len()
	}

	pub fn insert(&mut self, row: Row) -> &mut Self {
		let change = TestChangeBuilder::new().insert(row).build();
		self.apply(change).expect("insert failed");
		self
	}

	pub fn update(&mut self, pre: Row, post: Row) -> &mut Self {
		let change = TestChangeBuilder::new().update(pre, post).build();
		self.apply(change).expect("update failed");
		self
	}

	pub fn remove(&mut self, row: Row) -> &mut Self {
		let change = TestChangeBuilder::new().remove(row).build();
		self.apply(change).expect("remove failed");
		self
	}

	pub fn calls(&self) -> &[Call] {
		self.calls.as_deref().expect("calls() needs a harness built with counting()")
	}

	pub fn clear_calls(&mut self) {
		if let Some(calls) = self.calls.as_mut() {
			calls.clear();
		}
	}

	pub fn history_len(&self) -> usize {
		self.history.len()
	}

	pub fn last_change(&self) -> Option<&Change> {
		self.history.last()
	}

	pub fn clear_history(&mut self) {
		self.history.clear();
	}

	pub fn version(&self) -> CommitVersion {
		self.txn.version()
	}

	pub fn set_version(&mut self, version: CommitVersion) {
		self.txn.set_version(version);
	}

	pub fn snapshot_state(&self) -> HashMap<EncodedKey, EncodedBytes> {
		self.txn.pending()
			.iter_sorted()
			.filter_map(|(key, write)| match write {
				PendingWrite::Set(bytes) => Some((key.clone(), bytes.clone())),
				PendingWrite::Remove {
					..
				} => None,
			})
			.collect()
	}

	pub fn group_state(&self) -> HashMap<EncodedKey, EncodedBytes> {
		self.snapshot_state()
			.into_iter()
			.filter(|(key, _)| {
				OperatorStateKey::decode(key)
					.is_none_or(|decoded| !decoded.keyspace.is_operator_queue())
			})
			.collect()
	}

	pub fn restore_state(&mut self, snapshot: HashMap<EncodedKey, EncodedBytes>) {
		*self.txn.pending_mut() = Pending::new();
		*self.txn.operator_queues_mut() = TxnOperatorQueues::default();
		let mut queued: BTreeMap<(OperatorId, KeyspaceId), Vec<OperatorQueueEntry>> = BTreeMap::new();
		for (key, value) in snapshot {
			match OperatorStateKey::decode(&key).filter(|decoded| decoded.keyspace.is_operator_queue()) {
				Some(decoded) => queued
					.entry((decoded.operator, decoded.keyspace))
					.or_default()
					.push((EncodedKey::new(decoded.suffix), EncodedPodRow::from(value))),
				None => self.txn.pending_mut().insert(vec![key], vec![value]),
			}
		}
		for ((operator, queue), rows) in queued {
			self.txn.operator_queue_push(operator, queue, rows);
		}
	}

	pub fn reset(&mut self) -> Result<(), SdkError> {
		*self.txn.pending_mut() = Pending::new();
		*self.txn.operator_queues_mut() = TxnOperatorQueues::default();
		self.txn.source_watermark_cache().clear();
		self.txn.row_shape_cache(self.operator_id).clear();
		self.txn.set_version(CommitVersion(1));
		self.history.clear();
		self.clear_calls();

		self.operator = Self::mount_operator(
			self.binding,
			self.operator_id,
			&self.params,
			&self.with,
			self.input_layout.as_ref(),
		)?;
		Ok(())
	}

	pub fn remount_with_input_layout(&mut self, layout: RowLayout) -> Result<(), SdkError> {
		self.operator =
			Self::mount_operator(self.binding, self.operator_id, &self.params, &self.with, Some(&layout))?;
		self.input_layout = Some(layout);
		Ok(())
	}

	pub fn operator_id(&self) -> OperatorId {
		self.operator_id
	}

	pub fn sample(&self) -> Option<OperatorSample> {
		self.operator.sample()
	}
}

impl<C: MountedOperator + OperatorMetadata + 'static> Subject for InProcessOperatorHarness<C> {
	fn apply(&mut self, change: Change) -> Result<Change, ValueError> {
		InProcessOperatorHarness::apply(self, change).map_err(Into::into)
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		self.operator.output_layout()
	}

	fn tick(&mut self, at_ms: u64) -> Result<Option<Change>, ValueError> {
		let at = DateTime::from_epoch_millis(
			i64::try_from(at_ms).expect("chaos harness tick time fits in i64 milliseconds"),
		)?;
		let fired_from = self.history.len();
		self.advance_flow_watermark(at)?;
		let diffs: Diffs =
			self.history[fired_from..].iter().flat_map(|change| change.diffs.iter().cloned()).collect();
		if diffs.is_empty() {
			return Ok(None);
		}
		Ok(Some(Change::from_flow(self.operator_id, ChangeVersion::from(self.version()), diffs, at)))
	}
}

impl<C: MountedOperator + OperatorMetadata + 'static> Index<usize> for InProcessOperatorHarness<C> {
	type Output = Change;

	fn index(&self, index: usize) -> &Self::Output {
		&self.history[index]
	}
}

#[cfg(test)]
mod tests;
