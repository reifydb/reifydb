// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, hash::Hash, slice::from_ref};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, operator::state::OperatorState},
};
use reifydb_flow_async::{operator::host::TxnHostContext, transaction::FlowTransaction};
use reifydb_flow_window::state_access::{get, set};
use reifydb_macro::operator_state;
use reifydb_model::{
	actors::pending::PendingWrite,
	common::{CommitVersion, OperatorClass},
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::suffix_width_of,
		state::{GroupStateKey, KeyspaceId, group_key::IntoGroupStateKey},
	},
	metrics::heap::HeapSize,
};
use reifydb_runtime::context::clock::{Clock, MockClock};
use reifydb_sdk::flow::operator::windowed::guest_as_host::GuestAsHost;
use reifydb_testing::{
	in_context,
	sdk::{
		binding::{Binding, Undeclared},
		in_process::transaction::TestFlowTransaction,
	},
};

const OPERATOR: OperatorId = OperatorId(1);

/// A bare `String` cannot be a state key: `IntoGroupStateKey` exists to force every key through the operator-state
/// framing, so this wrapper frames the test's keys exactly as an operator would.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct TestKey(String);

impl TestKey {
	fn new(key: &str) -> Self {
		Self(key.to_string())
	}
}

impl HeapSize for TestKey {
	fn heap_size(&self) -> usize {
		self.0.capacity()
	}
}

/// A composite key, framed the same way. Mirrors an operator keyed on more than one value.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct TestPair(TestKey, TestKey);

impl HeapSize for TestPair {
	fn heap_size(&self) -> usize {
		self.0.heap_size() + self.1.heap_size()
	}
}

impl IntoGroupStateKey for &TestPair {
	fn into_group_state_key(self) -> GroupStateKey {
		let mut suffix = Vec::with_capacity(self.0.0.len() + self.1.0.len() + 1);
		suffix.extend_from_slice(self.0.0.as_bytes());
		suffix.push(0xFF);
		suffix.extend_from_slice(self.1.0.as_bytes());
		accumulator_key(&suffix)
	}
}

impl IntoGroupStateKey for &TestKey {
	fn into_group_state_key(self) -> GroupStateKey {
		accumulator_key(self.0.as_bytes())
	}
}

fn accumulator_key(id: &[u8]) -> GroupStateKey {
	let width =
		suffix_width_of(KeyspaceId::GUEST_ACCUMULATOR).expect("the guest accumulator keyspace is catalogued");
	assert!(id.len() <= width, "a fixture id must fit the keyspace's slot width");
	let mut slot = id.to_vec();
	slot.resize(width, 0);
	GroupStateKey::root(KeyspaceId::GUEST_ACCUMULATOR, slot)
}

#[operator_state]
#[derive(Default, Clone, Debug, PartialEq)]
struct CounterState {
	count: i64,
}

impl HeapSize for CounterState {
	fn heap_size(&self) -> usize {
		0
	}
}

#[operator_state]
#[derive(Default, Clone, Debug, PartialEq)]
struct SumState {
	total: i64,
}

impl HeapSize for SumState {
	fn heap_size(&self) -> usize {
		0
	}
}

struct Host {
	txn: TestFlowTransaction,
}

impl Host {
	fn new() -> Self {
		Self {
			txn: TestFlowTransaction::new(CommitVersion(1), Clock::Mock(MockClock::new(0))),
		}
	}

	fn save<K, V>(&mut self, binding: Binding, entries: &[(K, V)])
	where
		K: Hash + Eq + Clone + HeapSize,
		for<'a> &'a K: IntoGroupStateKey,
		V: Clone + OperatorState + HeapSize,
	{
		let mut txn_host = TxnHostContext::new(&mut self.txn, OPERATOR);
		in_context!(binding, &mut txn_host, OPERATOR, OperatorClass::Windowed, Undeclared, |ctx| {
			for entry in entries {
				set(&mut GuestAsHost(ctx), vec![entry.clone()]).expect("Set failed");
			}
		})
		.accepted();
	}

	fn load<K, V>(&mut self, binding: Binding, keys: &[K]) -> Vec<Option<V>>
	where
		K: Hash + Eq + Clone + HeapSize,
		for<'a> &'a K: IntoGroupStateKey,
		V: Clone + OperatorState + HeapSize,
	{
		let mut txn_host = TxnHostContext::new(&mut self.txn, OPERATOR);
		in_context!(binding, &mut txn_host, OPERATOR, OperatorClass::Windowed, Undeclared, |ctx| keys
			.iter()
			.map(|key| get(&mut GuestAsHost(ctx), from_ref(key)).expect("Get failed").remove(0))
			.collect())
		.accepted()
	}

	fn snapshot_state(&self) -> HashMap<EncodedKey, EncodedBytes> {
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
}

#[test]
fn test_set_and_get() {
	for binding in Binding::ALL {
		let mut host = Host::new();

		let key = TestKey::new("test_key");
		let value = CounterState {
			count: 42,
		};

		host.save(binding, &[(key.clone(), value.clone())]);

		// Nothing buffers the write, so the value must be in host storage the moment set returns.
		assert_eq!(host.snapshot_state().len(), 1, "on {binding:?}");

		assert_eq!(host.load(binding, &[key]), vec![Some(value)], "on {binding:?}");
	}
}

#[test]
fn test_set_persists_to_host_storage_on_the_set_itself() {
	for binding in Binding::ALL {
		let mut host = Host::new();

		let key = TestKey::new("persist_key");
		let value = CounterState {
			count: 100,
		};

		// Set is the sole point at which state reaches host storage; a guest that never sets writes nothing.
		host.save(binding, &[(key.clone(), value.clone())]);
		let persisted = host.snapshot_state();
		assert_eq!(persisted.len(), 1, "on {binding:?}: Set must write through to host storage");

		// A later context must observe the same bytes, or the write only reached the guest side.
		assert_eq!(
			host.load(binding, &[key]),
			vec![Some(value)],
			"on {binding:?}: the persisted row must read back across a fresh context"
		);
		assert_eq!(
			host.snapshot_state(),
			persisted,
			"on {binding:?}: a read must leave host storage byte-identical"
		);
	}
}

#[test]
fn test_multiple_keys() {
	for binding in Binding::ALL {
		let mut host = Host::new();

		let entries: Vec<(TestKey, SumState)> = (0..5)
			.map(|i| {
				(
					TestKey::new(&format!("sum_{}", i)),
					SumState {
						total: i * 10,
					},
				)
			})
			.collect();
		host.save(binding, &entries);

		// Five distinct keys must frame five distinct rows; a collision would silently overwrite.
		assert_eq!(host.snapshot_state().len(), 5, "on {binding:?}");

		let (keys, values): (Vec<TestKey>, Vec<SumState>) = entries.into_iter().unzip();
		assert_eq!(
			host.load(binding, &keys),
			values.into_iter().map(Some).collect::<Vec<_>>(),
			"on {binding:?}"
		);
	}
}

#[test]
fn test_tuple_keys() {
	for binding in Binding::ALL {
		let mut host = Host::new();

		let key1 = TestPair(TestKey::new("base"), TestKey::new("quote"));
		let key2 = TestPair(TestKey::new("foo"), TestKey::new("bar"));
		let value1 = SumState {
			total: 100,
		};
		let value2 = SumState {
			total: 200,
		};

		host.save(binding, &[(key1.clone(), value1.clone()), (key2.clone(), value2.clone())]);

		// Two composite keys must never frame onto one row, otherwise the second set eats the first.
		assert_eq!(host.snapshot_state().len(), 2, "on {binding:?}");

		assert_eq!(host.load(binding, &[key1, key2]), vec![Some(value1), Some(value2)], "on {binding:?}");
	}
}

#[test]
fn test_get_reloads_from_host_storage() {
	for binding in Binding::ALL {
		let mut host = Host::new();

		let key = TestKey::new("miss_hit_key");
		let value = CounterState {
			count: 123,
		};

		host.save(binding, &[(key.clone(), value.clone())]);

		// A reader that never saw the write can only answer from host storage, never from an in-process copy.
		assert_eq!(host.load(binding, from_ref(&key)), vec![Some(value.clone())], "on {binding:?}");

		// A get must never consume the row, otherwise the next read of the same key strands the operator.
		assert_eq!(host.load(binding, from_ref(&key)), vec![Some(value)], "on {binding:?}");
	}
}
