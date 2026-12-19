// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
use reifydb_codec::row::operator::state::decode;
use reifydb_codec::{key::encoded::EncodedKey, row::bytes::EncodedBytes};
#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
use reifydb_core::internal_err;
#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
use reifydb_core::key::operator::keyspace::timer::TimerWheelKey;
#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
use reifydb_core::state::typed::SuffixBytes;
use reifydb_core::{
	interface::store::WalkStep,
	key::{
		any::TaggedKey,
		operator::state::{KeyspaceId, OperatorStateKey},
	},
};
use reifydb_flow_async::{
	operator::HostOperator,
	transaction::{FlowTransaction, operator_queue::OperatorQueueExtension},
};
use reifydb_testing_chaos::operator::forget_pass::StateFootprint;
#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
use reifydb_testing_sdk::in_process::harness::ArmedTimer;
use reifydb_transaction::multi::RangeScope;
use reifydb_value::{error::ValueError, value::datetime::DateTime};

use crate::harness::Harness;

const SESSION_KEYSPACES: [KeyspaceId; 3] = [KeyspaceId::SESSION, KeyspaceId::SESSION_MEMBER, KeyspaceId::ROW_INDEX];

impl<O: HostOperator> Harness<O> {
	pub fn footprint(&mut self) -> Result<StateFootprint, ValueError> {
		let operator = self.operator.id();
		let mut txn = self.begin(DateTime::default());
		let items = txn
			.range(OperatorStateKey::node_range(operator), RangeScope::All, WalkStep::of(1024))
			.collect::<Result<Vec<_>, ValueError>>()?;
		let sealing_windows = txn
			.operator_queue_peek(
				operator,
				KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL,
				Bound::Unbounded,
				usize::MAX,
			)
			.len();
		let mut footprint = StateFootprint {
			sealing_windows,
			..StateFootprint::default()
		};
		for item in &items {
			if let TaggedKey::OperatorState(state) = &item.key
				&& state.keyspace.is_operator_queue()
			{
				continue;
			}
			if let TaggedKey::OperatorState(state) = &item.key
				&& SESSION_KEYSPACES.contains(&state.keyspace)
			{
				footprint.session_rows += 1;
			}
			match &item.key {
				TaggedKey::OperatorState(state) if state.keyspace.is_identity() => {
					footprint.identity_rows += 1
				}
				TaggedKey::OperatorState(state) if state.group.is_root() => {
					footprint.node_scoped_data_rows += 1
				}
				_ => footprint.data_rows += 1,
			}
		}
		self.end(txn);
		Ok(footprint)
	}

	pub fn state_items(&mut self) -> Result<Vec<(EncodedKey, EncodedBytes)>, ValueError> {
		let operator = self.operator.id();
		let mut txn = self.begin(DateTime::default());
		let items = txn
			.range(OperatorStateKey::node_range(operator), RangeScope::All, WalkStep::of(1024))
			.filter(|item| {
				!matches!(item, Ok(item) if matches!(&item.key, TaggedKey::OperatorState(state) if state.keyspace.is_operator_queue()))
			})
			.map(|item| item.map(|item| (item.key.encode(), item.bytes)))
			.collect::<Result<Vec<_>, ValueError>>()?;
		self.end(txn);
		Ok(items)
	}

	#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
	pub fn armed_timers(&mut self) -> Result<Vec<ArmedTimer>, ValueError> {
		let operator = self.operator.id();
		let mut txn = self.begin(DateTime::default());
		let entries = txn.operator_queue_peek(
			operator,
			KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL,
			Bound::Unbounded,
			usize::MAX,
		);
		self.end(txn);
		let mut armed = Vec::new();
		for (wheel_key, row) in entries {
			let Some(wheel) = TimerWheelKey::from_suffix_bytes(wheel_key.as_slice()) else {
				return internal_err!("a timer wheel row carries no due, kind and id");
			};
			let key: Vec<u8> = decode(&row)?;
			armed.push(ArmedTimer {
				due: wheel.due.0,
				kind: wheel.kind.0,
				key,
			});
		}
		Ok(armed)
	}
}
