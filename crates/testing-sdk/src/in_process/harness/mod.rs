// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, marker::PhantomData, ops::Index};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, layout::RowLayout, pod::EncodedPodRow},
};
use reifydb_core::{
	actors::pending::{Pending, PendingWrite},
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::{dictionary::Dictionary, flow::OperatorId},
		change::{Change, Diffs},
	},
	key::operator::{
		keyspace::timer::TimerWheelKey,
		state::{KeyspaceId, OperatorStateKey, group::GroupId},
	},
	metrics::heap::OperatorSample,
	operator_with::ApplyWith,
	state::{timer::TimerKind, typed::SuffixBytes},
};
use reifydb_flow_async::{
	operator::{
		HostOperator,
		apply::{ApplyOperator, output_layout_of},
		host::TxnHostContext,
	},
	timer::{Timer, timers_per_scan::TimersPerScan, wheel::TimerWheel},
	transaction::FlowTransaction,
};
use reifydb_runtime::context::clock::{Clock, MockClock};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{MountedOperator, OperatorMetadata, mount::mount, state::decode_payload},
};
use reifydb_testing_chaos::operator::{event::Row, subject::Subject};
use reifydb_value::{
	config::ExtensionParams,
	count::Count,
	error::ValueError,
	value::{Value, datetime::DateTime},
};

use crate::{
	builders::TestChangeBuilder,
	in_process::{
		counting::{Call, CountingHost},
		transaction::TestFlowTransaction,
	},
	laid::assert_change_declared_optional,
	output::single_change,
};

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
	operator: ApplyOperator,
	input_layout: Option<RowLayout>,
	txn: TestFlowTransaction,
	params: HashMap<String, Value>,
	with: ApplyWith,
	operator_id: OperatorId,
	history: Vec<Change>,
	calls: Option<Vec<Call>>,
	_phantom: PhantomData<C>,
}

impl<C: MountedOperator + OperatorMetadata + 'static> InProcessOperatorHarness<C> {
	pub fn builder() -> InProcessOperatorHarnessBuilder<C> {
		InProcessOperatorHarnessBuilder::new()
	}

	fn mount_operator(
		operator_id: OperatorId,
		params: &HashMap<String, Value>,
		with: &ApplyWith,
		input: Option<&RowLayout>,
	) -> Result<ApplyOperator, SdkError> {
		let logic = C::create(operator_id, &ExtensionParams::new("operator", params.clone()), with)?;
		let mounted = mount(logic, operator_id, <C as OperatorMetadata>::CAPABILITIES);
		let declared = mounted.output_layout()?.map(|layout| layout.user_layout()).transpose()?;
		let sources = match input {
			Some(_) => mounted.output_dictionaries(),
			None => Vec::new(),
		};
		let layout = output_layout_of(input.map(RowLayout::user_layout).transpose()?, declared, &sources)?;
		Ok(ApplyOperator::new(layout, operator_id, mounted, with)?
			.with_input_layout(input.cloned())
			.with_bound_layouts()?)
	}

	pub fn apply(&mut self, input: Change) -> Result<Change, SdkError> {
		if let Some(layout) = self.input_layout.as_ref() {
			assert_change_declared_optional(layout, &input);
		}
		let forget = self.operator.forget();
		let version = input.version;
		let host = TxnHostContext::with_forget(&mut self.txn, self.operator_id, forget);
		let output = match self.calls.as_mut() {
			Some(calls) => self.operator.apply(&mut CountingHost::new(host, calls), input)?,
			None => self.operator.apply(&mut { host }, input)?,
		};
		let output = single_change(output, self.operator_id, version)?;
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
		let forget = self.operator.forget();
		let host = TxnHostContext::with_forget(&mut self.txn, self.operator_id, forget);
		let timer = Timer {
			due: at,
			kind,
			key: EncodedKey::new(key),
		};
		let output = match self.calls.as_mut() {
			Some(calls) => self.operator.on_timer(&mut CountingHost::new(host, calls), timer)?,
			None => self.operator.on_timer(&mut { host }, timer)?,
		};
		let version = ChangeVersion::from(self.version());
		let output = output.map(|output| single_change(output, self.operator_id, version)).transpose()?;
		if let Some(change) = &output {
			self.history.push(change.clone());
		}
		Ok(output)
	}

	pub fn armed_timers(&self) -> Vec<ArmedTimer> {
		self.txn.pending()
			.iter_sorted()
			.filter_map(|(key, write)| {
				let PendingWrite::Set(bytes) = write else {
					return None;
				};
				let decoded = OperatorStateKey::decode(key)?;
				if decoded.operator != self.operator_id
					|| !decoded.group.is_root() || decoded.keyspace != KeyspaceId::TIMER_WHEEL
				{
					return None;
				}
				let wheel = TimerWheelKey::from_suffix_bytes(&decoded.suffix)?;
				let key = decode_payload::<Vec<u8>>(&EncodedPodRow::from(bytes.clone()))
					.expect("an armed timer row must carry the key it was armed with");
				Some(ArmedTimer {
					due: wheel.due.0,
					kind: wheel.kind.0,
					key,
				})
			})
			.collect()
	}

	pub fn advance_flow_watermark(&mut self, at: DateTime) -> Result<usize, SdkError> {
		let flow_watermark = self.txn.flow_watermark().map_or(at, |current| current.max(at));
		self.txn.set_flow_watermark(flow_watermark);
		let mut fired = 0usize;
		for _ in 0..ROUNDS_MAX {
			let due = TimerWheel::take_due(
				self.operator_id,
				&mut self.txn,
				at,
				TimersPerScan::MAX.timers(),
				None,
			)?;
			if due.timers.is_empty() {
				return Ok(fired);
			}
			for timer in due.timers {
				self.fire_timer(timer.due, timer.kind, timer.key.as_slice())?;
				fired += 1;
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
				OperatorStateKey::decode(key).is_none_or(|decoded| {
					decoded.keyspace != KeyspaceId::TIMER_WHEEL
						&& decoded.keyspace != KeyspaceId::TIMER_INDEX
				})
			})
			.collect()
	}

	pub fn restore_state(&mut self, snapshot: HashMap<EncodedKey, EncodedBytes>) {
		let pending = self.txn.pending_mut();
		*pending = Pending::new();
		for (key, value) in snapshot {
			pending.insert(vec![key], vec![value]);
		}
	}

	pub fn reset(&mut self) -> Result<(), SdkError> {
		*self.txn.pending_mut() = Pending::new();
		self.txn.take_armed();
		self.txn.source_watermark_cache().clear();
		self.txn.row_shape_cache(self.operator_id).clear();
		self.txn.set_version(CommitVersion(1));
		self.history.clear();
		self.clear_calls();

		self.operator =
			Self::mount_operator(self.operator_id, &self.params, &self.with, self.input_layout.as_ref())?;
		Ok(())
	}

	pub fn remount_with_input_layout(&mut self, layout: RowLayout) -> Result<(), SdkError> {
		self.operator = Self::mount_operator(self.operator_id, &self.params, &self.with, Some(&layout))?;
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

pub struct InProcessOperatorHarnessBuilder<C: MountedOperator + OperatorMetadata + 'static> {
	params: HashMap<String, Value>,
	with: ApplyWith,
	operator_id: OperatorId,
	version: CommitVersion,
	clock: Clock,
	dictionaries: Vec<(Dictionary, Vec<Value>)>,
	counting: bool,
	input_layout: Option<RowLayout>,
	_phantom: PhantomData<C>,
}

impl<C: MountedOperator + OperatorMetadata + 'static> Default for InProcessOperatorHarnessBuilder<C> {
	fn default() -> Self {
		Self::new()
	}
}

impl<C: MountedOperator + OperatorMetadata + 'static> InProcessOperatorHarnessBuilder<C> {
	pub fn new() -> Self {
		Self {
			params: HashMap::new(),
			with: ApplyWith::default(),
			operator_id: OperatorId(1),
			version: CommitVersion(1),
			clock: Clock::Mock(MockClock::new(0)),
			dictionaries: Vec::new(),
			counting: false,
			input_layout: None,
			_phantom: PhantomData,
		}
	}

	pub fn with_clock(mut self, clock: Clock) -> Self {
		self.clock = clock;
		self
	}

	pub fn with_params<I, K>(mut self, params: I) -> Self
	where
		I: IntoIterator<Item = (K, Value)>,
		K: Into<String>,
	{
		self.params = params.into_iter().map(|(k, v)| (k.into(), v)).collect();
		self
	}

	pub fn add_param(mut self, key: impl Into<String>, value: Value) -> Self {
		self.params.insert(key.into(), value);
		self
	}

	pub fn with(mut self, with: ApplyWith) -> Self {
		self.with = with;
		self
	}

	pub fn with_node_id(mut self, operator_id: OperatorId) -> Self {
		self.operator_id = operator_id;
		self
	}

	pub fn with_version(mut self, version: CommitVersion) -> Self {
		self.version = version;
		self
	}

	pub fn with_dictionary(mut self, dictionary: Dictionary, values: Vec<Value>) -> Self {
		self.dictionaries.push((dictionary, values));
		self
	}

	pub fn counting(mut self) -> Self {
		self.counting = true;
		self
	}

	pub fn with_input_layout(mut self, layout: RowLayout) -> Self {
		self.input_layout = Some(layout);
		self
	}

	pub fn build(self) -> Result<InProcessOperatorHarness<C>, SdkError> {
		let txn = TestFlowTransaction::new(self.version, self.clock);
		for (dictionary, values) in &self.dictionaries {
			txn.catalog().cache().set_dictionary(dictionary.id, CommitVersion(1), Some(dictionary.clone()));
			txn.dictionary_allocators().intern_batch(dictionary, values)?;
		}

		let operator = InProcessOperatorHarness::<C>::mount_operator(
			self.operator_id,
			&self.params,
			&self.with,
			self.input_layout.as_ref(),
		)?;

		Ok(InProcessOperatorHarness {
			operator,
			input_layout: self.input_layout,
			txn,
			params: self.params,
			with: self.with,
			operator_id: self.operator_id,
			history: Vec::new(),
			calls: self.counting.then(Vec::new),
			_phantom: PhantomData,
		})
	}
}

#[cfg(test)]
mod tests;
